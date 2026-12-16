package slurm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	commonIL "github.com/interlink-hq/interlink/pkg/interlink"
	v1 "k8s.io/api/core/v1"
)

// testUser is a user that exists only by its IDs: the tests need no passwd entry.
var testUser = User{Name: "alice", UID: 12345, GID: 12346, Groups: []uint32{12346, 12347}}

// needFileUserSwitch skips a test where the process cannot take another user's
// file rights: it needs Linux and CAP_SETUID and CAP_SETGID, which root has.
func needFileUserSwitch(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		t.Skip("needs Linux and root, to switch to another user's file rights")
	}
}

// sharedTempDir is a temporary directory that every user can enter, unlike
// t.TempDir(), whose parent only its owner can.
func sharedTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "userfiles")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// ownerOf is the UID and GID that own path.
func ownerOf(t *testing.T, path string) (uint32, uint32) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	return st.Uid, st.Gid
}

// homeOf makes a home directory that belongs to user, which only user can enter.
func homeOf(t *testing.T, user User) string {
	t.Helper()
	home := filepath.Join(sharedTempDir(t), user.Name)
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(home, int(user.UID), int(user.GID)); err != nil {
		t.Fatal(err)
	}
	return home
}

func TestWithUserFileAccessWithoutUser(t *testing.T) {
	ran := false
	err := withUserFileAccess(nil, func() error {
		ran = true
		return errors.New("from writeFiles")
	})
	if !ran || err == nil || err.Error() != "from writeFiles" {
		t.Fatalf("withUserFileAccess(nil) ran = %v, err = %v; want writeFiles run and its error", ran, err)
	}
}

func TestWithUserFileAccessWritesAsUser(t *testing.T) {
	needFileUserSwitch(t)
	home := homeOf(t, testUser)
	file := filepath.Join(home, "interlink", "job.slurm")

	err := withUserFileAccess(&testUser, func() error {
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			return err
		}
		return os.WriteFile(file, []byte("#!/bin/bash\n"), 0o644)
	})
	if err != nil {
		t.Fatalf("withUserFileAccess() = %v", err)
	}
	for _, path := range []string{filepath.Dir(file), file} {
		if uid, gid := ownerOf(t, path); uid != testUser.UID || gid != testUser.GID {
			t.Errorf("%s belongs to %d:%d, want %d:%d", path, uid, gid, testUser.UID, testUser.GID)
		}
	}

	// The plugin itself keeps its own user.
	own := filepath.Join(sharedTempDir(t), "plugin-file")
	if err := os.WriteFile(own, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if uid, _ := ownerOf(t, own); uid != uint32(os.Geteuid()) {
		t.Errorf("a file the plugin wrote afterwards belongs to UID %d, want %d", uid, os.Geteuid())
	}
}

func TestWithUserFileAccessHasOnlyTheUsersRights(t *testing.T) {
	needFileUserSwitch(t)
	// A directory only the plugin can write to, as its DataRootFolder.
	pluginDir := sharedTempDir(t)

	err := withUserFileAccess(&testUser, func() error {
		return os.WriteFile(filepath.Join(pluginDir, "WorkDir.path"), nil, 0o600)
	})
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("writing in the plugin's directory as the user = %v, want permission denied", err)
	}
}

func TestWithUserFileAccessPassesOnPanic(t *testing.T) {
	needFileUserSwitch(t)
	defer func() {
		if r := recover(); r != "chmod failed" {
			t.Fatalf("recovered %v, want the panic of writeFiles", r)
		}
	}()
	withUserFileAccess(&testUser, func() error { panic("chmod failed") }) //nolint:errcheck // it panics
	t.Fatal("withUserFileAccess returned instead of panicking")
}

// With RunJobsAsPodUser, the job files are in the user's home and belong to the
// user, and the plugin's own files stay in DataRootFolder.
func TestSubmitHandlerWritesWorkDirAsUser(t *testing.T) {
	needFileUserSwitch(t)
	user := testUser
	user.Home = homeOf(t, user)
	stubUserLookup(t, map[string]User{user.Name: user}, nil)
	sbatch := filepath.Join(t.TempDir(), "sbatch")
	if err := os.WriteFile(sbatch, []byte("#!/bin/sh\necho 'Submitted batch job 42'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	dataRoot := t.TempDir() + "/"
	pod := podWithUserAnnotation(user.Name)
	pod.UID = "0a1b2c3d-1111-2222-3333-444455556666"
	pod.Spec.Containers = []v1.Container{{Name: "workload", Image: busyboxImage, Env: []v1.EnvVar{{Name: "A", Value: "1"}}}}
	body, err := json.Marshal(commonIL.RetrievedPodData{Pod: pod})
	if err != nil {
		t.Fatal(err)
	}
	jids := map[string]*JidStruct{}
	h := &SidecarHandler{
		Config: SlurmConfig{
			Sbatchpath:       sbatch,
			ContainerRuntime: singularityRuntime,
			SingularityPath:  singularityRuntime,
			DataRootFolder:   dataRoot,
			RunJobsAsPodUser: true,
		},
		JIDs: &jids,
		Ctx:  context.Background(),
	}
	rec := httptest.NewRecorder()
	h.SubmitHandler(rec, httptest.NewRequest(http.MethodPost, "/create", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("SubmitHandler() code = %d, body %q", rec.Code, rec.Body.String())
	}

	workDir := filepath.Join(user.Home, "interlink", "ns-"+string(pod.UID))
	for _, name := range []string{"", "job.slurm", "job.sh", "workload_envfile.properties"} {
		if uid, gid := ownerOf(t, filepath.Join(workDir, name)); uid != user.UID || gid != user.GID {
			t.Errorf("%s belongs to %d:%d, want the user's %d:%d", filepath.Join(workDir, name), uid, gid, user.UID, user.GID)
		}
	}
	filesPath := dataRoot + "ns-" + string(pod.UID)
	recorded, err := os.ReadFile(filesPath + "/WorkDir.path")
	if err != nil || string(recorded) != workDir {
		t.Fatalf("WorkDir.path = %q, %v; want %q", recorded, err, workDir)
	}
	if uid, _ := ownerOf(t, filesPath+"/WorkDir.path"); uid != uint32(os.Geteuid()) {
		t.Errorf("WorkDir.path belongs to UID %d, want the plugin's %d", uid, os.Geteuid())
	}
}
