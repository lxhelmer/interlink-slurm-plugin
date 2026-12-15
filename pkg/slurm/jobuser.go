package slurm

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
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

// errUnknownUser is a UID that the host's user database does not know.
var errUnknownUser = errors.New("unknown user")

// resolveJobUID picks the UID a pod's job runs as, in increasing priority:
// DefaultUID, the flavor's UID, and the pod's securityContext.runAsUser. A
// negative runAsUser is ignored. nil when none is set.
func resolveJobUID(config SlurmConfig, pod v1.Pod, flavor *FlavorResolution) *int64 {
	var uid *int64
	if config.DefaultUID != nil {
		uid = config.DefaultUID
	}
	if flavor != nil && flavor.UID != nil {
		uid = flavor.UID
	}
	if pod.Spec.SecurityContext != nil && pod.Spec.SecurityContext.RunAsUser != nil && *pod.Spec.SecurityContext.RunAsUser >= 0 {
		v := *pod.Spec.SecurityContext.RunAsUser
		uid = &v
	}
	return uid
}

// minUID is the configured MinUID, or DefaultMinUID when it is not set.
func (c SlurmConfig) minUID() int64 {
	if c.MinUID != nil {
		return *c.MinUID
	}
	return DefaultMinUID
}

// lookupJobUser finds a user by UID. It is a variable so that tests need no
// real accounts.
var lookupJobUser = lookupUserNSS

// lookupUserNSS asks NSS (getent passwd, id -G) for the user, so that accounts
// that only exist in LDAP (through sssd or nslcd) are found. Go's os/user only
// reads /etc/passwd when built with CGO_ENABLED=0, as the releases are.
func lookupUserNSS(ctx context.Context, uid int64) (JobUser, error) {
	out, err := exec.CommandContext(ctx, "getent", "passwd", strconv.FormatInt(uid, 10)).Output()
	if err != nil {
		var ee *exec.ExitError
		// getent exits 2 when the key is not found.
		if errors.As(err, &ee) && ee.ExitCode() == 2 {
			return JobUser{}, errUnknownUser
		}
		return JobUser{}, fmt.Errorf("getent passwd %d: %w", uid, err)
	}
	u, err := parsePasswdLine(strings.TrimSpace(string(out)))
	if err != nil {
		return JobUser{}, err
	}
	if int64(u.UID) != uid {
		return JobUser{}, fmt.Errorf("getent passwd %d returned UID %d", uid, u.UID)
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
// the pod is at fault (no UID, one below MinUID, an unknown user) and false when
// the lookup itself failed.
type jobUserError struct {
	err        error
	badRequest bool
}

func (e *jobUserError) Error() string { return e.err.Error() }
func (e *jobUserError) Unwrap() error { return e.err }

// jobUserFor resolves the user a pod's job runs as when RunJobsAsPodUser is on.
// It returns nil, nil when the switch is off.
func jobUserFor(ctx context.Context, config SlurmConfig, pod v1.Pod, flavor *FlavorResolution) (*JobUser, error) {
	if !config.RunJobsAsPodUser {
		return nil, nil
	}
	uid := resolveJobUID(config, pod, flavor)
	if uid == nil {
		return nil, &jobUserError{badRequest: true, err: fmt.Errorf("pod %s/%s has no UID: set spec.securityContext.runAsUser (RunJobsAsPodUser is on)", pod.Namespace, pod.Name)}
	}
	if lowest := config.minUID(); *uid < lowest {
		return nil, &jobUserError{badRequest: true, err: fmt.Errorf("pod %s/%s: UID %d is below MinUID %d", pod.Namespace, pod.Name, *uid, lowest)}
	}
	u, err := lookupJobUser(ctx, *uid)
	if errors.Is(err, errUnknownUser) {
		return nil, &jobUserError{badRequest: true, err: fmt.Errorf("pod %s/%s: no user has UID %d", pod.Namespace, pod.Name, *uid)}
	}
	if err != nil {
		return nil, &jobUserError{err: fmt.Errorf("pod %s/%s: looking up UID %d: %w", pod.Namespace, pod.Name, *uid, err)}
	}
	return &u, nil
}
