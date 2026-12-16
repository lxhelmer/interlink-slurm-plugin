package slurm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"

	exec2 "github.com/alexellis/go-execute/pkg/v1"
)

// commandAsUser builds a command that runs as user: its UID, primary GID and
// every group it belongs to, with HOME, USER and LOGNAME set to its own. The
// plugin needs CAP_SETUID and CAP_SETGID for it (setcap cap_setuid,cap_setgid+ep
// on the binary); the kernel refuses the switch otherwise and the command does
// not start.
func commandAsUser(ctx context.Context, user *User, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{Uid: user.UID, Gid: user.GID, Groups: user.Groups},
	}
	cmd.Env = environmentForUser(os.Environ(), user)
	return cmd
}

// environmentForUser is env with HOME, USER and LOGNAME replaced by user's, so
// that the command and anything it starts do not look in the plugin's home.
func environmentForUser(env []string, user *User) []string {
	replaced := map[string]string{"HOME": user.Home, "USER": user.Name, "LOGNAME": user.Name}
	out := make([]string, 0, len(env)+len(replaced))
	for _, kv := range env {
		key, _, _ := strings.Cut(kv, "=")
		if _, ok := replaced[key]; !ok {
			out = append(out, kv)
		}
	}
	for _, key := range []string{"HOME", "USER", "LOGNAME"} {
		out = append(out, key+"="+replaced[key])
	}
	return out
}

// runShellCommand runs command with args through bash -c, as go-execute's
// ExecTask with Shell: true does, so that a SbatchPath, SqueuePath or
// ScancelPath holding a wrapper with its own arguments keeps working. With user
// nil it runs as the plugin's own user through ExecTask, exactly as before;
// otherwise as user, in dir when dir is not empty. As with ExecTask, a command
// that ran and failed is no error: its exit code and stderr are in the result.
func runShellCommand(ctx context.Context, user *User, dir, command string, args ...string) (exec2.ExecResult, error) {
	if user == nil {
		return exec2.ExecTask{Command: command, Args: args, Shell: true, Cwd: dir}.Execute()
	}
	script := command
	if len(args) > 0 {
		script += " " + strings.Join(args, " ")
	}
	cmd := commandAsUser(ctx, user, "/bin/bash", "-c", script)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		return exec2.ExecResult{}, fmt.Errorf("running %s as user %s (UID %d): %w", command, user.Name, user.UID, err)
	}
	exitCode := 0
	if err := cmd.Wait(); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			return exec2.ExecResult{}, fmt.Errorf("running %s as user %s (UID %d): %w", command, user.Name, user.UID, err)
		}
		exitCode = ee.ExitCode()
	}
	return exec2.ExecResult{Stdout: stdout.String(), Stderr: stderr.String(), ExitCode: exitCode}, nil
}

// lookupRecordedUser finds the user a submitted pod's job runs as, from the
// name recorded at submission, to run scancel and squeue as that user. It is
// nil, nil when RunJobsAsPodUser is off or the pod was submitted without a user
// (before the switch was turned on). MinUID is checked again: it may have been
// raised since.
func lookupRecordedUser(ctx context.Context, config SlurmConfig, entry *JidStruct) (*User, error) {
	if !config.RunJobsAsPodUser || entry == nil || entry.User == "" {
		return nil, nil
	}
	u, err := lookupUserByName(ctx, entry.User)
	if err != nil {
		return nil, fmt.Errorf("pod %s/%s: looking up its user %q: %w", entry.PodNamespace, entry.PodUID, entry.User, err)
	}
	if lowest := config.effectiveMinUID(); int64(u.UID) < lowest {
		return nil, fmt.Errorf("pod %s/%s: user %s has UID %d, below MinUID %d", entry.PodNamespace, entry.PodUID, u.Name, u.UID, lowest)
	}
	return &u, nil
}
