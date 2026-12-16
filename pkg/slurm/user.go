package slurm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
)

// DefaultMinUID is the lowest UID a pod may run as when RunJobsAsPodUser is on
// and MinUID is not set: below it are system and service accounts.
const DefaultMinUID int64 = 1000

// User is the Linux user (an LDAP account) a pod's job runs as when
// RunJobsAsPodUser is on.
type User struct {
	Name   string
	UID    uint32
	GID    uint32 // primary group
	Groups []uint32
	Home   string
}

// UserAnnotation is the user name a pod's job runs as when RunJobsAsPodUser
// is on, looked up in LDAP through NSS. The plugin trusts it, so the cluster must
// control who may set it (an admission policy such as Kyverno's).
const UserAnnotation = "slurm-job.vk.io/user"

// errUserNotFound means getent passwd found no user by that name.
var errUserNotFound = errors.New("user not found")

// validUserNameRe is what the annotation may hold: a user name. It starts with a
// letter or "_", so getent cannot read it as a UID nor getent or id as an option.
var validUserNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.@-]*$`)

// effectiveMinUID is the configured MinUID, or DefaultMinUID when it is not set.
func (c SlurmConfig) effectiveMinUID() int64 {
	if c.MinUID != nil {
		return *c.MinUID
	}
	return DefaultMinUID
}

// getentCommand and idCommand are the programs lookupUserByName runs. They are
// variables so that tests can put stand-ins in their place.
var (
	getentCommand = "getent"
	idCommand     = "id"
)

// lookupUserByName finds a user by name, with its UID, primary GID, every group
// it belongs to and its home. It asks NSS (getent passwd, id -G), so that
// accounts that only exist in LDAP (through sssd or nslcd) are found: Go's
// os/user only reads /etc/passwd when built with CGO_ENABLED=0, as the releases
// are.
func lookupUserByName(ctx context.Context, name string) (User, error) {
	out, err := exec.CommandContext(ctx, getentCommand, "passwd", name).Output()
	if err != nil {
		var ee *exec.ExitError
		// getent exits 2 when the key is not found.
		if errors.As(err, &ee) && ee.ExitCode() == 2 {
			return User{}, errUserNotFound
		}
		return User{}, fmt.Errorf("getent passwd %s: %w%s", name, err, stderrOf(err))
	}
	// getent passwd returns one entry per key it is given.
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 1 {
		return User{}, fmt.Errorf("getent passwd %s returned %d entries", name, len(lines))
	}
	u, err := parsePasswdLine(lines[0])
	if err != nil {
		return User{}, err
	}
	if u.Name != name {
		return User{}, fmt.Errorf("getent passwd %s returned user %s (UID %d)", name, u.Name, u.UID)
	}

	// id -G lists the primary group and every supplementary one, LDAP ones too.
	out, err = exec.CommandContext(ctx, idCommand, "-G", u.Name).Output()
	if err != nil {
		return User{}, fmt.Errorf("id -G %s: %w%s", u.Name, err, stderrOf(err))
	}
	for _, f := range strings.Fields(string(out)) {
		g, err := strconv.ParseUint(f, 10, 32)
		if err != nil {
			return User{}, fmt.Errorf("id -G %s: bad group %q", u.Name, f)
		}
		u.Groups = append(u.Groups, uint32(g))
	}
	return u, nil
}

// stderrOf is ": " and what a failed command wrote to stderr, or "" when it
// wrote nothing, so that the error says why the lookup failed.
func stderrOf(err error) string {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		if msg := strings.TrimSpace(string(ee.Stderr)); msg != "" {
			return ": " + msg
		}
	}
	return ""
}

// parsePasswdLine reads one passwd(5) line: name:password:uid:gid:gecos:home:shell.
func parsePasswdLine(line string) (User, error) {
	f := strings.Split(line, ":")
	if len(f) != 7 {
		return User{}, fmt.Errorf("bad passwd entry %q", line)
	}
	uid, err := strconv.ParseUint(f[2], 10, 32)
	if err != nil {
		return User{}, fmt.Errorf("bad UID in passwd entry %q", line)
	}
	gid, err := strconv.ParseUint(f[3], 10, 32)
	if err != nil {
		return User{}, fmt.Errorf("bad GID in passwd entry %q", line)
	}
	if f[0] == "" {
		return User{}, fmt.Errorf("empty user name in passwd entry %q", line)
	}
	return User{Name: f[0], UID: uint32(uid), GID: uint32(gid), Home: f[5]}, nil
}

// resolvePodUserError is why resolvePodUser found no user for a pod. podAtFault
// is true when the pod is to blame (no or a malformed annotation, an unknown
// user, a UID below MinUID), answered with 400, and false when the lookup itself
// failed, answered with 500.
type resolvePodUserError struct {
	err        error
	podAtFault bool
}

func (e *resolvePodUserError) Error() string { return e.err.Error() }
func (e *resolvePodUserError) Unwrap() error { return e.err }

// resolvePodUser looks up the user that UserAnnotation names and checks its UID
// against MinUID, when RunJobsAsPodUser is on. It returns nil, nil when the switch is off.
// runAsUser, the flavor's UID and DefaultUID play no part in it.
func resolvePodUser(ctx context.Context, config SlurmConfig, pod v1.Pod) (*User, error) {
	if !config.RunJobsAsPodUser {
		return nil, nil
	}
	rejectPod := func(format string, a ...any) (*User, error) {
		return nil, &resolvePodUserError{podAtFault: true, err: fmt.Errorf("pod %s/%s: "+format, append([]any{pod.Namespace, pod.Name}, a...)...)}
	}
	name, ok := pod.Annotations[UserAnnotation]
	if !ok || name == "" {
		return rejectPod("no %s annotation (RunJobsAsPodUser is on)", UserAnnotation)
	}
	if !validUserNameRe.MatchString(name) || len(name) > 256 {
		return rejectPod("%s %q is not a user name", UserAnnotation, name)
	}
	u, err := lookupUserByName(ctx, name)
	if errors.Is(err, errUserNotFound) {
		return rejectPod("no user %q", name)
	}
	if err != nil {
		return nil, &resolvePodUserError{err: fmt.Errorf("pod %s/%s: looking up user %q: %w", pod.Namespace, pod.Name, name, err)}
	}
	if lowest := config.effectiveMinUID(); int64(u.UID) < lowest {
		return rejectPod("user %s has UID %d, below MinUID %d", u.Name, u.UID, lowest)
	}
	return &u, nil
}

// userWorkDir is the work directory of a pod whose job runs as user:
// <home>/interlink/<namespace>-<podUID>, in the user's own home. The
// slurm-job.vk.io/job-workdir annotation plays no part in it.
func userWorkDir(user User, namespace, podUID string) (string, error) {
	if !isValidWorkDir(user.Home) {
		return "", fmt.Errorf("user %s has home %q, not an absolute path", user.Name, user.Home)
	}
	return filepath.Join(user.Home, "interlink", namespace+"-"+podUID), nil
}

// removeWorkDir removes a pod's work directory with the file rights of user, or
// as the plugin itself when user is nil.
func removeWorkDir(user *User, workDir string) error {
	return withUserFileAccess(user, func() error { return os.RemoveAll(workDir) })
}
