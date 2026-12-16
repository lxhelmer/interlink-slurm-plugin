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
	"syscall"
	"testing"

	commonIL "github.com/interlink-hq/interlink/pkg/interlink"
	v1 "k8s.io/api/core/v1"
)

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

// homeOf makes a home folder for user that only user may enter, as on a
// login node where the plugin's service user cannot open users' homes.
func homeOf(t *testing.T, user User) string {
	t.Helper()
	home := filepath.Join(openDir(t), user.Name)
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(home, int(user.UID), int(user.GID)); err != nil {
		t.Fatal(err)
	}
	return home
}

// The tests below really switch users, so they only run as root.

func TestPodFileWriterWritesAsUser(t *testing.T) {
	requireRoot(t)
	home := homeOf(t, nobody)
	files := podFileWriter{user: &nobody}
	dir := filepath.Join(home, "interlink", "ns-pod")
	file := filepath.Join(dir, "configMaps", "cfg", "key")

	if err := files.MkdirAll(filepath.Dir(file), os.ModePerm); err != nil {
		t.Fatal(err)
	}
	if err := files.WriteFile(file, []byte("value\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := files.WriteJobFile(dir+"/job.sh", []byte("#!/bin/bash\n")); err != nil {
		t.Fatal(err)
	}
	if err := files.Chmod(dir+"/job.sh", 0o774); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{dir, file, dir + "/job.sh"} {
		if uid, gid := ownerOf(t, path); uid != nobody.UID || gid != nobody.GID {
			t.Errorf("%s belongs to %d:%d, want nobody's %d:%d", path, uid, gid, nobody.UID, nobody.GID)
		}
	}
	for path, want := range map[string]os.FileMode{file: 0o640, dir + "/job.sh": 0o774} {
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != want {
			t.Errorf("%s has mode %v (%v), want %v", path, info.Mode().Perm(), err, want)
		}
	}
	if got, err := files.ReadFile(file); err != nil || string(got) != "value\n" {
		t.Errorf("ReadFile() = %q, %v; want value", got, err)
	}
	if _, err := files.ReadFile(dir + "/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadFile() of a missing file = %v, want fs.ErrNotExist", err)
	}

	// removeStaleFiles lists and removes as the user, too.
	if err := removeStaleFiles(files, filepath.Join(dir, "configMaps"), map[string][]byte{}); err != nil {
		t.Fatal(err)
	}
	if entries, err := files.ListTree(filepath.Join(dir, "configMaps")); err != nil || len(entries) != 0 {
		t.Errorf("after removeStaleFiles the folder holds %v (%v), want nothing", entries, err)
	}
	if err := files.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("RemoveAll() left %s (%v)", dir, err)
	}
}

func TestPodFileWriterHasOnlyTheUsersRights(t *testing.T) {
	requireRoot(t)
	// A folder only the plugin may write in, as its DataRootFolder.
	pluginDir := t.TempDir()
	err := podFileWriter{user: &nobody}.WriteFile(filepath.Join(pluginDir, "WorkDir.path"), nil, 0o600)
	if err == nil {
		t.Fatal("nobody wrote in the plugin's folder")
	}
}

// With the switch on, /create writes the job files in the user's home, as the
// user, and the plugin's own files in DataRootFolder.
func TestSubmitHandlerWritesWorkDirAsUser(t *testing.T) {
	requireRoot(t)
	user := nobody
	user.Home = homeOf(t, user)
	stubUserLookup(t, map[string]User{"nobody": user}, nil)
	sbatch := filepath.Join(openDir(t), "sbatch")
	if err := os.WriteFile(sbatch, []byte("#!/bin/sh\necho 'Submitted batch job 42'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	dataRoot := t.TempDir() + "/"
	pod := podWithUserAnnotation("nobody")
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
	if recorded, err := os.ReadFile(filesPath + "/WorkDir.path"); err != nil || string(recorded) != workDir {
		t.Fatalf("WorkDir.path = %q, %v; want %q", recorded, err, workDir)
	}
	if uid, _ := ownerOf(t, filesPath+"/WorkDir.path"); uid != uint32(os.Geteuid()) {
		t.Errorf("WorkDir.path belongs to UID %d, want the plugin's %d", uid, os.Geteuid())
	}
}
