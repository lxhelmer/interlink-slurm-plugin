package slurm

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
)

// DefaultMinUID is the lowest UID a pod may run as when RunJobsAsPodUser is on
// and MinUID is not set: below it are system and service accounts.
const DefaultMinUID int64 = 1000

// JobUser is the account a pod's job runs as when RunJobsAsPodUser is on.
type JobUser struct {
	Name   string
	UID    uint32
	GID    uint32 // primary group
	Groups []uint32
	Home   string
}

// JobUserAnnotation is the user name a pod's job runs as when RunJobsAsPodUser
// is on, looked up in LDAP through NSS. The plugin trusts it, so the cluster must
// control who may set it (an admission policy such as Kyverno's).
const JobUserAnnotation = "slurm-job.vk.io/job-user"

// errUnknownUser is a user that the host's user database does not know.
var errUnknownUser = errors.New("unknown user")

// jobUserNameRe is what the annotation may hold: a user name. It starts with a
// letter or "_", so getent cannot read it as a UID nor getent or id as an option.
var jobUserNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.@-]*$`)

// minUID is the configured MinUID, or DefaultMinUID when it is not set.
func (c SlurmConfig) minUID() int64 {
	if c.MinUID != nil {
		return *c.MinUID
	}
	return DefaultMinUID
}

// lookupJobUser finds a user by name. It is a variable so that tests need no
// real accounts.
var lookupJobUser = lookupUserNSS

// lookupUserNSS asks NSS (getent passwd, id -G) for the user, so that accounts
// that only exist in LDAP (through sssd or nslcd) are found. Go's os/user only
// reads /etc/passwd when built with CGO_ENABLED=0, as the releases are.
func lookupUserNSS(ctx context.Context, name string) (JobUser, error) {
	out, err := exec.CommandContext(ctx, "getent", "passwd", name).Output()
	if err != nil {
		var ee *exec.ExitError
		// getent exits 2 when the key is not found.
		if errors.As(err, &ee) && ee.ExitCode() == 2 {
			return JobUser{}, errUnknownUser
		}
		return JobUser{}, fmt.Errorf("getent passwd %s: %w", name, err)
	}
	// getent passwd returns one entry per key it is given.
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 1 {
		return JobUser{}, fmt.Errorf("getent passwd %s returned %d entries", name, len(lines))
	}
	u, err := parsePasswdLine(lines[0])
	if err != nil {
		return JobUser{}, err
	}
	if u.Name != name {
		return JobUser{}, fmt.Errorf("getent passwd %s returned user %s (UID %d)", name, u.Name, u.UID)
	}

	// id -G lists the primary group and every supplementary one, LDAP ones too.
	out, err = exec.CommandContext(ctx, "id", "-G", u.Name).Output()
	if err != nil {
		return JobUser{}, fmt.Errorf("id -G %s: %w", u.Name, err)
	}
	for _, f := range strings.Fields(string(out)) {
		g, err := strconv.ParseUint(f, 10, 32)
		if err != nil {
			return JobUser{}, fmt.Errorf("id -G %s: bad group %q", u.Name, f)
		}
		u.Groups = append(u.Groups, uint32(g))
	}
	return u, nil
}

// parsePasswdLine reads one passwd(5) line: name:password:uid:gid:gecos:home:shell.
func parsePasswdLine(line string) (JobUser, error) {
	f := strings.Split(line, ":")
	if len(f) != 7 {
		return JobUser{}, fmt.Errorf("bad passwd entry %q", line)
	}
	uid, err := strconv.ParseUint(f[2], 10, 32)
	if err != nil {
		return JobUser{}, fmt.Errorf("bad UID in passwd entry %q", line)
	}
	gid, err := strconv.ParseUint(f[3], 10, 32)
	if err != nil {
		return JobUser{}, fmt.Errorf("bad GID in passwd entry %q", line)
	}
	if f[0] == "" {
		return JobUser{}, fmt.Errorf("empty user name in passwd entry %q", line)
	}
	return JobUser{Name: f[0], UID: uint32(uid), GID: uint32(gid), Home: f[5]}, nil
}

// jobUserError is a pod that cannot run as its own user. badRequest is true when
// the pod is at fault (no or a malformed annotation, an unknown user, a UID
// below MinUID) and false when the lookup itself failed.
type jobUserError struct {
	err        error
	badRequest bool
}

func (e *jobUserError) Error() string { return e.err.Error() }
func (e *jobUserError) Unwrap() error { return e.err }

// jobUserFor looks up the user that JobUserAnnotation names and checks its UID
// against MinUID, when RunJobsAsPodUser is on. It returns nil, nil when the switch is off.
// runAsUser, the flavor's UID and DefaultUID play no part in it.
func jobUserFor(ctx context.Context, config SlurmConfig, pod v1.Pod) (*JobUser, error) {
	if !config.RunJobsAsPodUser {
		return nil, nil
	}
	bad := func(format string, a ...any) (*JobUser, error) {
		return nil, &jobUserError{badRequest: true, err: fmt.Errorf("pod %s/%s: "+format, append([]any{pod.Namespace, pod.Name}, a...)...)}
	}
	name, ok := pod.Annotations[JobUserAnnotation]
	if !ok || name == "" {
		return bad("no %s annotation (RunJobsAsPodUser is on)", JobUserAnnotation)
	}
	if !jobUserNameRe.MatchString(name) || len(name) > 256 {
		return bad("%s %q is not a user name", JobUserAnnotation, name)
	}
	u, err := lookupJobUser(ctx, name)
	if errors.Is(err, errUnknownUser) {
		return bad("no user %q", name)
	}
	if err != nil {
		return nil, &jobUserError{err: fmt.Errorf("pod %s/%s: looking up user %q: %w", pod.Namespace, pod.Name, name, err)}
	}
	if lowest := config.minUID(); int64(u.UID) < lowest {
		return bad("user %s has UID %d, below MinUID %d", u.Name, u.UID, lowest)
	}
	return &u, nil
}
