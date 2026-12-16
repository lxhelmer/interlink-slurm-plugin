//go:build !linux

package slurm

import "errors"

// setThreadFileUser is only possible on Linux: elsewhere RunJobsAsPodUser
// refuses to write a pod's files.
func setThreadFileUser(user User) error {
	return errors.New("running a pod's job as its user needs Linux")
}
