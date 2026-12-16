package slurm

import (
	"fmt"
	"runtime"
)

// withUserFileAccess runs writeFiles with the file system rights of user: what
// writeFiles creates belongs to the user and its primary group, and it can read
// and write only what the user can. With user nil it runs writeFiles as the
// plugin itself, as before RunJobsAsPodUser.
//
// The plugin keeps its own user. Only one OS thread takes the user's file
// rights: a new goroutine locks itself to its thread (runtime.LockOSThread),
// switches that thread's file UID, file GID and groups (setThreadFileUser), and
// runs writeFiles there. The goroutine never unlocks the thread, so Go ends the
// thread together with the goroutine and no other goroutine ever runs on it.
//
// writeFiles must do its work in this goroutine: a goroutine that it starts
// runs on another thread, with the plugin's rights.
func withUserFileAccess(user *User, writeFiles func() error) error {
	if user == nil {
		return writeFiles()
	}
	type outcome struct {
		err      error
		panicked bool
		panicVal any
	}
	done := make(chan outcome, 1)
	go func() {
		runtime.LockOSThread()
		// No runtime.UnlockOSThread: see above.
		defer func() {
			if r := recover(); r != nil {
				done <- outcome{panicked: true, panicVal: r}
			}
		}()
		if err := setThreadFileUser(*user); err != nil {
			done <- outcome{err: fmt.Errorf("taking the file rights of user %s (UID %d): %w", user.Name, user.UID, err)}
			return
		}
		done <- outcome{err: writeFiles()}
	}()
	result := <-done
	if result.panicked {
		// A panic is passed on in the caller's goroutine, where net/http recovers
		// it as before, instead of stopping the plugin.
		panic(result.panicVal)
	}
	return result.err
}
