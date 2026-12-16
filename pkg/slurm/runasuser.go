package slurm

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
)

// setCommandUser makes cmd, built by the caller with exec.CommandContext and
// not yet started, run as user: its UID, primary GID and every group it belongs
// to, with HOME, USER and LOGNAME set to its own so that the command (and a job
// sbatch copies the environment into) does not use the plugin's. The plugin
// needs CAP_SETUID and CAP_SETGID for it (setcap cap_setuid,cap_setgid+ep on
// the binary); without them the command does not start.
func setCommandUser(cmd *exec.Cmd, user *User) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{Uid: user.UID, Gid: user.GID, Groups: user.Groups},
	}
	env := cmd.Env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = environmentForUser(env, user)
}

// environmentForUser is env with HOME, USER and LOGNAME replaced by user's.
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
