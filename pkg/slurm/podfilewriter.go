package slurm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// podFileWriter writes the files of a pod's work dir: the job script, env
// files, volume files and folders.
//
// With RunJobsAsPodUser off it has no user and writes them directly, as the
// plugin always did. With the switch on it has the pod's user and does each
// change through a short helper command (/bin/sh with mkdir, cat, chmod, rm,
// find) that runs as that user (commandAsUser): the work dir is in the user's
// home, which the plugin's own service user may not open, and what the helper
// creates belongs to the user. Starting a process as another user needs
// cap_setuid and cap_setgid on the plugin binary.
//
// The zero value, podFileWriter{}, writes directly.
type podFileWriter struct {
	user *User // nil: write as the plugin's own user
}

// fileHelperTimeout is how long one helper command that writes may run
// before it is killed, e.g. on a hung network filesystem.
const fileHelperTimeout = 2 * time.Minute

// fileHelperMissingExitCode is the exit code of a helper script that found no file.
const fileHelperMissingExitCode = 3

// The helper scripts. Each gets the path as "$1".
const (
	// mkdirScript creates the folder and its parents with the default mode,
	// 0777 minus the umask, which is what os.MkdirAll gives with os.ModePerm
	// and, with the usual umask 022, with 0755.
	mkdirScript = `exec mkdir -p -- "$1"`
	// writeFileScript writes its stdin to the file. A new file gets mode $2
	// (octal) minus the umask, as with os.WriteFile; an existing one keeps its
	// mode. The umask is widened to leave out what $2 leaves out.
	writeFileScript = `if [ ! -e "$1" ]; then umask "$(printf '%o' $(( $(umask) | (0777 & ~$2) )))"; fi
exec cat > "$1"`
	chmodScript      = `exec chmod -- "$2" "$1"`
	removeFileScript = `exec rm -f -- "$1"`
	removeAllScript  = `exec rm -rf -- "$1"`
	readFileScript   = `test -e "$1" || exit 3; exec cat -- "$1"`
	// listTreeScript prints every file and folder below $1: its type (d for a
	// folder) and its path relative to $1, each entry ending in a NUL byte.
	listTreeScript = `test -e "$1" || exit 3; exec find "$1" -mindepth 1 -printf '%y %P\0'`
)

// octal is mode as an octal number with a leading 0, which the helper scripts
// read as octal.
func octal(mode os.FileMode) string {
	return "0" + strconv.FormatUint(uint64(mode.Perm()), 8)
}

// MkdirAll creates the folder path and its parents, like os.MkdirAll. As the
// user the folders get the default mode (see mkdirScript).
func (w podFileWriter) MkdirAll(path string, perm os.FileMode) error {
	if w.user == nil {
		return os.MkdirAll(path, perm)
	}
	_, err := w.runHelperAsUser(path, mkdirScript, nil, path)
	return err
}

// WriteFile writes data to the file at path, like os.WriteFile: a new file
// gets perm minus the umask.
func (w podFileWriter) WriteFile(path string, data []byte, perm os.FileMode) error {
	if w.user == nil {
		return os.WriteFile(path, data, perm)
	}
	_, err := w.runHelperAsUser(path, writeFileScript, data, path, octal(perm))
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
	_, err := w.runHelperAsUser(path, chmodScript, nil, path, octal(mode))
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
	_, err := w.runHelperAsUser(path, removeFileScript, nil, path)
	return err
}

// RemoveAll removes path and everything below it, like os.RemoveAll.
func (w podFileWriter) RemoveAll(path string) error {
	if w.user == nil {
		return os.RemoveAll(path)
	}
	_, err := w.runHelperAsUser(path, removeAllScript, nil, path)
	return err
}

// ReadFile returns the content of the file at path, like os.ReadFile. A
// missing file gives an error for which errors.Is(err, fs.ErrNotExist) is true.
func (w podFileWriter) ReadFile(path string) ([]byte, error) {
	if w.user == nil {
		return os.ReadFile(path) //nolint:gosec // the pod's own files
	}
	return w.runHelperAsUser(path, readFileScript, nil, path)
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
	out, err := w.runHelperAsUser(dir, listTreeScript, nil, dir)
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

// runHelperAsUser runs script with args as w.user (see commandAsUser), with
// stdin as its input, and returns what it printed. It runs in "/", which every
// user may enter. Exit code fileHelperMissingExitCode becomes an
// fs.ErrNotExist error for path.
func (w podFileWriter) runHelperAsUser(path, script string, stdin []byte, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), fileHelperTimeout)
	defer cancel()
	// "sh -c script name args...": name becomes $0, args become $1, $2, ...
	cmd := commandAsUser(ctx, w.user, "/bin/sh", append([]string{"-c", script, "interlink-write-as-user"}, args...)...)
	cmd.Dir = "/"
	cmd.Stdin = bytes.NewReader(stdin)
	out, err := cmd.Output()
	if err == nil {
		return out, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == fileHelperMissingExitCode {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	if !errors.As(err, &exitErr) {
		// The process did not start, e.g. the binary lacks cap_setuid/cap_setgid.
		return nil, fmt.Errorf("starting a helper as user %s (UID %d) to write %s: %w", w.user.Name, w.user.UID, path, err)
	}
	return nil, fmt.Errorf("writing %s as user %s (UID %d): %w%s", path, w.user.Name, w.user.UID, err, stderrOf(err))
}
