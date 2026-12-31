package slurm

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPodFileReaderWithoutUser checks that with no user (RunJobsAsPodUser off)
// the files are read directly, as before.
func TestPodFileReaderWithoutUser(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "run-main.out")
	if err := os.WriteFile(logPath, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	missingPath := filepath.Join(dir, "missing")
	files := podFileReader{}

	if got, err := files.ReadFile(logPath); err != nil || string(got) != "hello" {
		t.Errorf("ReadFile = %q, %v; want \"hello\", nil", got, err)
	}
	if _, err := files.ReadFile(missingPath); !os.IsNotExist(err) {
		t.Errorf("ReadFile of a missing file: err = %v, want a not-exist error", err)
	}
	if err := files.CheckExists(logPath); err != nil {
		t.Errorf("CheckExists of an existing file = %v, want nil", err)
	}
	if err := files.CheckExists(missingPath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("CheckExists of a missing file = %v, want fs.ErrNotExist", err)
	}
	if got, next, err := files.ReadFrom(logPath, 1, 3); err != nil || string(got) != "ell" || next != 4 {
		t.Errorf("ReadFrom(1, 3) = %q, %d, %v; want \"ell\", 4, nil", got, next, err)
	}
}

// TestPodFileReaderAsUser runs the helper commands as the user "nobody". Only
// root may start a process as another user, so it is skipped otherwise.
func TestPodFileReaderAsUser(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to run the helper as another user")
	}
	const nobodyID = 65534
	nobody := &User{Name: "nobody", UID: nobodyID, GID: nobodyID, Groups: []uint32{nobodyID}}

	// root/ (0755, root)
	//   rootOnly      (0600, root): nobody may not read it
	//   userDir/      (0700, nobody)
	//     run-main.out (0600, nobody)
	root, err := os.MkdirTemp("", "podfiles")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	if err := os.Chmod(root, 0o755); err != nil {
		t.Fatal(err)
	}
	rootOnlyPath := filepath.Join(root, "rootOnly")
	if err := os.WriteFile(rootOnlyPath, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	userDir := filepath.Join(root, "userDir")
	if err := os.Mkdir(userDir, 0o700); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(userDir, "run-main.out")
	if err := os.WriteFile(logPath, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{userDir, logPath} {
		if err := os.Chown(p, nobodyID, nobodyID); err != nil {
			t.Fatal(err)
		}
	}
	missingPath := filepath.Join(userDir, "missing")
	files := podFileReader{user: nobody}

	t.Run("ReadFile", func(t *testing.T) {
		if got, err := files.ReadFile(logPath); err != nil || string(got) != "hello" {
			t.Errorf("ReadFile = %q, %v; want \"hello\", nil", got, err)
		}
		if _, err := files.ReadFile(missingPath); !os.IsNotExist(err) || !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("ReadFile of a missing file: err = %v, want a not-exist error", err)
		}
		// The proof that the helper ran as nobody: root could read this file.
		_, err := files.ReadFile(rootOnlyPath)
		if err == nil || errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "Permission denied") {
			t.Errorf("ReadFile of a file only root may read: err = %v, want permission denied", err)
		}
	})
	t.Run("CheckExists", func(t *testing.T) {
		if err := files.CheckExists(logPath); err != nil {
			t.Errorf("CheckExists of an existing file = %v, want nil", err)
		}
		if err := files.CheckExists(missingPath); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("CheckExists of a missing file = %v, want fs.ErrNotExist", err)
		}
	})
	t.Run("ReadFrom", func(t *testing.T) {
		tests := []struct {
			name           string
			path           string
			offset, limit  int64
			want           string
			wantNextOffset int64
		}{
			{"from the start", logPath, 0, 100, "hello", 5},
			{"from an offset, limited", logPath, 1, 3, "ell", 4},
			{"at the end", logPath, 5, 100, "", 5},
			{"truncated file is read again from the start", logPath, 50, 2, "he", 2},
			{"missing file reads as empty", missingPath, 7, 100, "", 7},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				got, next, err := files.ReadFrom(tt.path, tt.offset, tt.limit)
				if err != nil || string(got) != tt.want || next != tt.wantNextOffset {
					t.Errorf("ReadFrom(%d, %d) = %q, %d, %v; want %q, %d, nil", tt.offset, tt.limit, got, next, err, tt.want, tt.wantNextOffset)
				}
			})
		}
	})
}

// TestPodFileReaderWithUserLookupError checks that when the pod's user could not
// be found, every read returns that error and no content.
func TestPodFileReaderWithUserLookupError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run-main.out")
	if err := os.WriteFile(path, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	lookupErr := errors.New("sssd is down")
	files := podFileReader{userLookupErr: lookupErr}

	if got, err := files.ReadFile(path); !errors.Is(err, lookupErr) || got != nil {
		t.Errorf("ReadFile = %q, %v; want no content, %v", got, err, lookupErr)
	}
	if err := files.CheckExists(path); !errors.Is(err, lookupErr) {
		t.Errorf("CheckExists: err = %v, want %v", err, lookupErr)
	}
	if got, next, err := files.ReadFrom(path, 2, 10); !errors.Is(err, lookupErr) || got != nil || next != 2 {
		t.Errorf("ReadFrom = %q, %d, %v; want no content, 2, %v", got, next, err, lookupErr)
	}
}

func TestPodFileReaderForJob(t *testing.T) {
	stubUserLookup(t, map[string]User{
		"alice": {Name: "alice", UID: 1500, GID: 1500, Groups: []uint32{1500, 4000}, Home: "/home/alice"},
		"svc":   {Name: "svc", UID: 999, GID: 999, Groups: []uint32{999}, Home: "/var/lib/svc"},
	}, nil)
	on := SlurmConfig{RunJobsAsPodUser: true}
	tests := []struct {
		name    string
		config  SlurmConfig
		job     *JidStruct
		wantUID uint32 // 0: no user expected
		wantErr string
	}{
		{name: "RunJobsAsPodUser off: no user, even if one is recorded", config: SlurmConfig{}, job: &JidStruct{User: "alice"}},
		{name: "RunJobsAsPodUser on: finds the job's recorded user", config: on, job: &JidStruct{User: "alice"}, wantUID: 1500},
		{name: "pod has no job: no user", config: on, job: nil},
		{name: "job has no recorded user: no user", config: on, job: &JidStruct{}},
		{name: "recorded user does not exist: error", config: on, job: &JidStruct{User: "bob"}, wantErr: `looking up its user "bob"`},
		{name: "recorded user's UID is below MinUID: error", config: on, job: &JidStruct{User: "svc"}, wantErr: "below MinUID"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			files := podFileReaderForJob(context.Background(), tt.config, tt.job)
			switch {
			case tt.wantErr != "":
				if files.userLookupErr == nil || !strings.Contains(files.userLookupErr.Error(), tt.wantErr) {
					t.Errorf("userLookupErr = %v, want it to contain %q", files.userLookupErr, tt.wantErr)
				}
			case tt.wantUID != 0:
				if files.userLookupErr != nil || files.user == nil || files.user.UID != tt.wantUID {
					t.Errorf("got user %+v, err %v; want UID %d", files.user, files.userLookupErr, tt.wantUID)
				}
			default:
				if files.user != nil || files.userLookupErr != nil {
					t.Errorf("got user %+v, err %v; want neither", files.user, files.userLookupErr)
				}
			}
		})
	}
}
