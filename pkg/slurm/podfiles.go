package slurm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// podFileReader reads the files a pod's job writes in its work dir: container
// logs, exit-code files and probe results.
//
// With RunJobsAsPodUser off it has no user and reads them directly, as the
// plugin always did. With the switch on it has the pod's user and reads each file
// through a short helper command (/bin/sh with cat, test, stat, tail, head) that
// runs as that user: the plugin's own service user may not open the user's
// folders. Starting a process as another user needs cap_setuid and cap_setgid on
// the plugin binary.
//
// The zero value, podFileReader{}, reads directly.
type podFileReader struct {
	user *User // nil: read as the plugin's own user
	// userLookupErr is why the pod's user could not be found. When it is set,
	// every read fails with it, so that nothing is read as the wrong user.
	userLookupErr error
}

// helperCommandTimeout is how long one helper command may run before it is
// killed, e.g. on a hung network filesystem.
const helperCommandTimeout = 30 * time.Second

// helperShell runs the helper scripts below. Each script gets the file as "$1".
const helperShell = "/bin/sh"

// exitCodeFileMissing is the exit code of a helper script that found no file.
const exitCodeFileMissing = 3

// The helper scripts. "test -e" is checked first so that a missing file is told
// apart from any other failure by exit code alone, without reading error texts.
const (
	checkExistsScript = `test -e "$1" || exit 3`
	readFileScript    = `test -e "$1" || exit 3; exec cat -- "$1"`
	// readFromScript prints the offset it reads from on the first line ("0" when
	// the file shrank below the asked offset $2, i.e. it was truncated), then at
	// most $3 bytes of the file from that offset.
	readFromScript = `test -e "$1" || exit 3
size=$(stat -c %s -- "$1") || exit 1
offset=$2
if [ "$size" -lt "$offset" ]; then offset=0; fi
echo "$offset"
tail -c +$((offset + 1)) -- "$1" | head -c "$3"`
)

// ReadFile returns the content of the file at path, like os.ReadFile. A missing
// file gives an error for which errors.Is(err, fs.ErrNotExist) and os.IsNotExist
// are true.
func (r podFileReader) ReadFile(path string) ([]byte, error) {
	if r.userLookupErr != nil {
		return nil, r.userLookupErr
	}
	if r.user == nil {
		return os.ReadFile(path) //nolint:gosec // the pod's own files
	}
	return r.runHelperAsUser(path, readFileScript, path)
}

// CheckExists returns nil when a file exists at path, and an error for which
// errors.Is(err, fs.ErrNotExist) is true when it does not. As the user, a file
// in a folder the user may not open also counts as missing.
func (r podFileReader) CheckExists(path string) error {
	if r.userLookupErr != nil {
		return r.userLookupErr
	}
	if r.user == nil {
		_, err := os.Stat(path) //nolint:gosec // the pod's own files
		return err
	}
	_, err := r.runHelperAsUser(path, checkExistsScript, path)
	return err
}

// ReadFrom reads at most limit bytes of the file at path from offset. A file
// that shrank below offset (truncated) is read again from the start; a missing
// file reads as empty. It returns what it read and the offset after it, also on
// a failed read.
func (r podFileReader) ReadFrom(path string, offset, limit int64) ([]byte, int64, error) {
	if r.userLookupErr != nil {
		return nil, offset, r.userLookupErr
	}
	if r.user == nil {
		return readFromDirectly(path, offset, limit)
	}
	out, err := r.runHelperAsUser(path, readFromScript, path, strconv.FormatInt(offset, 10), strconv.FormatInt(limit, 10))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, offset, nil
	}
	if err != nil {
		return nil, offset, err
	}
	offsetLine, data, found := strings.Cut(string(out), "\n")
	if !found {
		return nil, offset, fmt.Errorf("reading %s as user %s: no offset in the helper's output", path, r.user.Name)
	}
	readOffset, err := strconv.ParseInt(offsetLine, 10, 64)
	if err != nil {
		return nil, offset, fmt.Errorf("reading %s as user %s: bad offset %q in the helper's output", path, r.user.Name, offsetLine)
	}
	return []byte(data), readOffset + int64(len(data)), nil
}

// openLog opens a log that ReadFrom reads directly. A variable so that tests
// can make it fail.
var openLog = os.Open

// readFromDirectly is ReadFrom without a user: it opens the file again each
// time, because on a network filesystem such as rclone an open handle may never
// see what the job appends from another host.
func readFromDirectly(path string, offset, limit int64) ([]byte, int64, error) {
	f, err := openLog(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, offset, nil
		}
		return nil, offset, err
	}
	defer f.Close()
	if fi, err := f.Stat(); err == nil && fi.Size() < offset {
		offset = 0
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, offset, err
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	return data, offset + int64(len(data)), err
}

// runHelperAsUser runs script with args as r.user (see commandAsUser) and
// returns what it printed. It runs in "/", which every user may enter. Exit code exitCodeFileMissing
// becomes an fs.ErrNotExist error for path.
func (r podFileReader) runHelperAsUser(path, script string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), helperCommandTimeout)
	defer cancel()
	// "sh -c script name args...": name becomes $0, args become $1, $2, ...
	cmd := commandAsUser(ctx, r.user, helperShell, append([]string{"-c", script, "interlink-read-as-user"}, args...)...)
	cmd.Dir = "/"
	out, err := cmd.Output()
	if err == nil {
		return out, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == exitCodeFileMissing {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	if !errors.As(err, &exitErr) {
		// The process did not start, e.g. the binary lacks cap_setuid/cap_setgid.
		return nil, fmt.Errorf("starting a helper as user %s (UID %d) to read %s: %w", r.user.Name, r.user.UID, path, err)
	}
	return nil, fmt.Errorf("reading %s as user %s (UID %d): %w%s", path, r.user.Name, r.user.UID, err, stderrOf(err))
}

// podFileReaderForJob is how /status and /getLogs read a pod's files: as the
// user recorded when its job was submitted (JidStruct.User, kept across plugin
// restarts in the bookkeeping folder) when RunJobsAsPodUser is on, else
// directly. A pod with no job yet, or submitted before the switch was turned
// on, is read directly.
func podFileReaderForJob(ctx context.Context, config SlurmConfig, job *JidStruct) podFileReader {
	user, err := lookupRecordedUser(ctx, config, job)
	return podFileReader{user: user, userLookupErr: err}
}
