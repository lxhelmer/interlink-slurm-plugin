package slurm

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// setThreadFileUser gives the calling OS thread the file rights of user: its
// groups, then its file GID and file UID. The file UID and GID decide who owns
// new files and what the thread may open; the thread's other IDs stay the
// plugin's. These system calls change only the calling thread, and they need
// the capabilities CAP_SETUID and CAP_SETGID (setcap cap_setuid,cap_setgid+ep on
// the plugin's binary).
func setThreadFileUser(user User) error {
	groups := make([]int, len(user.Groups))
	for i, g := range user.Groups {
		groups[i] = int(g)
	}
	if err := unix.Setgroups(groups); err != nil {
		return fmt.Errorf("setgroups: %w (does the plugin have CAP_SETGID?)", err)
	}
	// setfsgid and setfsuid report no error when they are refused: they return
	// the ID the thread had before. Calling them again with the same ID returns
	// the ID the thread has now.
	unix.SetfsgidRetGid(int(user.GID)) //nolint:errcheck // checked below
	if gid, _ := unix.SetfsgidRetGid(int(user.GID)); gid != int(user.GID) {
		return fmt.Errorf("setfsgid %d refused (does the plugin have CAP_SETGID?)", user.GID)
	}
	unix.SetfsuidRetUid(int(user.UID)) //nolint:errcheck // checked below
	if uid, _ := unix.SetfsuidRetUid(int(user.UID)); uid != int(user.UID) {
		return fmt.Errorf("setfsuid %d refused (does the plugin have CAP_SETUID?)", user.UID)
	}
	return nil
}
