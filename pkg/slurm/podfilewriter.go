package slurm

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// podFileWriter writes the files of a pod's work dir: the job script, env
// files, volume files and folders.
//
// With RunJobsAsPodUser off it has no user and writes them directly, as the
// plugin always did. With the switch on it has the pod's user and does each
// change through a short helper command (bash with mkdir, cat, chmod, rm,
// find) that runs as that user (setCommandUser): the work dir is in the user's
// home, which the plugin's own service user may not open, and what the helper
// creates belongs to the user. Starting a process as another user needs
// cap_setuid and cap_setgid on the plugin binary.
//
// The helper scripts run with /bin/bash and get the path as "$1", and a mode as
// an octal number with a leading 0 (%#o). The ones that read exit 3 for a
// missing file, so that it is told apart from any other failure by exit code
// alone.
//
// The zero value, podFileWriter{}, writes directly.
type podFileWriter struct {
	user *User // nil: write as the plugin's own user
}

// MkdirAll creates the folder path and its parents, like os.MkdirAll: every
// folder it creates gets perm minus the umask, one that exists keeps its mode.
func (w podFileWriter) MkdirAll(path string, perm os.FileMode) error {
	if w.user == nil {
		return os.MkdirAll(path, perm)
	}
	// The helper widens the umask to leave out what perm ($2) leaves out.
	script := `umask "$(printf '%o' $(( $(umask) | (0777 & ~$2) )))"
exec mkdir -p -- "$1"`
	_, err := w.runHelperAsUser(path, script, nil, path, fmt.Sprintf("%#o", perm.Perm()))
	return err
}

// WriteFile writes data to the file at path, like os.WriteFile: a new file
// gets perm minus the umask.
func (w podFileWriter) WriteFile(path string, data []byte, perm os.FileMode) error {
	if w.user == nil {
		return os.WriteFile(path, data, perm)
	}
	// The helper writes its stdin to the file. For a new file it widens the umask
	// to leave out what perm ($2) leaves out; an existing file keeps its mode.
	script := `if [ ! -e "$1" ]; then umask "$(printf '%o' $(( $(umask) | (0777 & ~$2) )))"; fi
exec cat > "$1"`
	_, err := w.runHelperAsUser(path, script, data, path, fmt.Sprintf("%#o", perm.Perm()))
	return err
}

// WriteJobFile writes data to a file that sbatch or the job reads. Directly,
// the file is opened write-only (createFile) and a failed close fails the
// write (closeJobFile), which is how rclone reports a failed upload. As the
// user, cat opens it write-only too and fails when its close fails.
func (w podFileWriter) WriteJobFile(path string, data []byte) error {
	if w.user != nil {
		return w.WriteFile(path, data, 0o666)
	}
	f, err := createFile(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	return closeJobFile(f)
}

// Chmod changes the mode of the file at path, like os.Chmod.
func (w podFileWriter) Chmod(path string, mode os.FileMode) error {
	if w.user == nil {
		return os.Chmod(path, mode)
	}
	_, err := w.runHelperAsUser(path, `exec chmod -- "$2" "$1"`, nil, path, fmt.Sprintf("%#o", mode.Perm()))
	return err
}

// RemoveFile removes the file at path. A missing file is no error.
func (w podFileWriter) RemoveFile(path string) error {
	if w.user == nil {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}
	_, err := w.runHelperAsUser(path, `exec rm -f -- "$1"`, nil, path)
	return err
}

// RemoveAll removes path and everything below it, like os.RemoveAll.
func (w podFileWriter) RemoveAll(path string) error {
	if w.user == nil {
		return os.RemoveAll(path)
	}
	_, err := w.runHelperAsUser(path, `exec rm -rf -- "$1"`, nil, path)
	return err
}

// ReadFile returns the content of the file at path, like os.ReadFile. A
// missing file gives an error for which errors.Is(err, fs.ErrNotExist) is true.
func (w podFileWriter) ReadFile(path string) ([]byte, error) {
	if w.user == nil {
		return os.ReadFile(path) //nolint:gosec // the pod's own files
	}
	return w.runHelperAsUser(path, `test -e "$1" || exit 3; exec cat -- "$1"`, nil, path)
}

// CheckExists returns nil when a file or folder exists at path, and an error
// for which errors.Is(err, fs.ErrNotExist) is true when it does not. As the
// user, a path in a folder the user may not open also counts as missing.
func (w podFileWriter) CheckExists(path string) error {
	if w.user == nil {
		_, err := os.Stat(path) //nolint:gosec // the pod's own paths
		return err
	}
	_, err := w.runHelperAsUser(path, `test -e "$1" || exit 3`, nil, path)
	return err
}

// treeEntry is one file or folder below a folder, by its path relative to it.
type treeEntry struct {
	relativePath string
	isDir        bool
}

// ListTree lists every file and folder below dir, a folder before what it
// holds. A missing dir gives an error for which errors.Is(err, fs.ErrNotExist)
// is true.
func (w podFileWriter) ListTree(dir string) ([]treeEntry, error) {
	var entries []treeEntry
	if w.user == nil {
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil || p == dir {
				return err
			}
			rel, err := filepath.Rel(dir, p)
			if err != nil {
				return err
			}
			entries = append(entries, treeEntry{relativePath: rel, isDir: d.IsDir()})
			return nil
		})
		return entries, err
	}
	// The helper prints every entry below dir as its type (d for a folder), a
	// space and its path relative to dir, each entry ending in a NUL byte.
	out, err := w.runHelperAsUser(dir, `test -e "$1" || exit 3; exec find "$1" -mindepth 1 -printf '%y %P\0'`, nil, dir)
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(string(out), "\x00") {
		if line == "" {
			continue
		}
		kind, rel, ok := strings.Cut(line, " ")
		if !ok {
			return nil, fmt.Errorf("listing %s as user %s: bad entry %q", dir, w.user.Name, line)
		}
		entries = append(entries, treeEntry{relativePath: rel, isDir: kind == "d"})
	}
	return entries, nil
}

// runHelperAsUser runs script with args as w.user (see setCommandUser), with
// stdin as its input, and returns what it printed. It runs in "/", which every
// user may enter. Exit code 3 becomes an fs.ErrNotExist error for path.
func (w podFileWriter) runHelperAsUser(path, script string, stdin []byte, args ...string) ([]byte, error) {
	// timeout stops the helper after 2 minutes, e.g. on a hung network filesystem.
	// It runs as the user too: the plugin itself may not stop another user's
	// process (that needs cap_kill), so a context's time limit has no effect here.
	// "bash -c script name args...": name becomes $0, args become $1, $2, ...
	cmd := exec.Command("timeout", append([]string{"-k", "5", "120", "/bin/bash", "-c", script, "interlink-write-as-user"}, args...)...) //nolint:gosec // the scripts above, with paths as arguments
	setCommandUser(cmd, w.user)
	cmd.Dir = "/"
	cmd.Stdin = bytes.NewReader(stdin)
	out, err := cmd.Output()
	if err == nil {
		return out, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 3 { // the script found no file
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 124 { // timeout stopped the script
		return nil, fmt.Errorf("writing %s as user %s (UID %d): no answer within 2 minutes", path, w.user.Name, w.user.UID)
	}
	if !errors.As(err, &exitErr) {
		// The process did not start, e.g. the binary lacks cap_setuid/cap_setgid.
		return nil, fmt.Errorf("starting a helper as user %s (UID %d) to write %s: %w", w.user.Name, w.user.UID, path, err)
	}
	return nil, fmt.Errorf("writing %s as user %s (UID %d): %w%s", path, w.user.Name, w.user.UID, err, stderrOf(err))
}
