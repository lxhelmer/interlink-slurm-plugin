package slurm

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	commonIL "github.com/interlink-hq/interlink/pkg/interlink"
)

// nobody is the user that the tests which really switch users run as.
var nobody = User{Name: "nobody", UID: 65534, GID: 65534, Groups: []uint32{65534}, Home: "/nonexistent"}

// requireRoot skips a test that switches users unless it runs as root. (A
// process with cap_setuid and cap_setgid may switch users too, but the tests
// also need root to give files to another user.)
//
// Do not run the tests as root on a real system, such as a login node or your
// own machine: run them as root only in a throwaway container or a pipeline.
func requireRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("switching users needs root: run it only in a throwaway container")
	}
}

// openDir is a temporary directory that every user may enter and write, so that
// a command running as nobody can reach the files a test puts there.
func openDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, d := range []string{filepath.Dir(dir), dir} {
		if err := os.Chmod(d, 0o777); err != nil { //nolint:gosec // test directory shared with the nobody user
			t.Fatal(err)
		}
	}
	return dir
}

func TestEnvironmentForUser(t *testing.T) {
	got := environmentForUser(&User{Name: "alice", Home: "/home/alice"})
	want := []string{"PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/home/alice", "USER=alice", "LOGNAME=alice"}
	if !slices.Equal(got, want) {
		t.Fatalf("environmentForUser() = %v, want %v", got, want)
	}
}

func TestSetCommandUserSetsCredential(t *testing.T) {
	alice := &User{Name: "alice", UID: 1500, GID: 1501, Groups: []uint32{1501, 4000}, Home: "/home/alice"}
	cmd := exec.CommandContext(context.Background(), "squeue", "--me")
	setCommandUser(cmd, alice)
	c := cmd.SysProcAttr.Credential
	if c == nil || c.Uid != 1500 || c.Gid != 1501 || !slices.Equal(c.Groups, []uint32{1501, 4000}) || c.NoSetGroups {
		t.Fatalf("setCommandUser() credential = %+v, want UID 1500, GID 1501, groups 1501 4000", c)
	}
	if !slices.Contains(cmd.Env, "HOME=/home/alice") {
		t.Fatalf("setCommandUser() env has no HOME=/home/alice: %v", cmd.Env)
	}
}

func TestLookupRecordedUser(t *testing.T) {
	alice := User{Name: "alice", UID: 1500, GID: 1500, Groups: []uint32{1500}, Home: "/home/alice"}
	on := SlurmConfig{RunJobsAsPodUser: true}
	tests := []struct {
		name     string
		config   SlurmConfig
		entry    *JidStruct
		wantUser string
		wantErr  string
	}{
		{name: "switch off", config: SlurmConfig{}, entry: &JidStruct{User: "alice"}},
		{name: "no entry", config: on},
		{name: "submitted without a user", config: on, entry: &JidStruct{}},
		{name: "recorded user", config: on, entry: &JidStruct{User: "alice"}, wantUser: "alice"},
		{name: "user gone", config: on, entry: &JidStruct{User: "bob"}, wantErr: "user not found"},
		{name: "MinUID raised since", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(2000)}, entry: &JidStruct{User: "alice"}, wantErr: "below MinUID 2000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubUserLookup(t, map[string]User{"alice": alice}, nil)
			u, err := lookupRecordedUser(context.Background(), tt.config, tt.entry)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("lookupRecordedUser() err = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("lookupRecordedUser() err = %v", err)
			}
			gotName := ""
			if u != nil {
				gotName = u.Name
			}
			if gotName != tt.wantUser {
				t.Fatalf("lookupRecordedUser() = %+v, want user %q", u, tt.wantUser)
			}
		})
	}
}

// With the switch on, the job's user comes from the annotation only: no --uid
// is added, and --uid and --gid from the flags annotation are dropped. With it
// off, the existing --uid stays.
func TestBuildSbatchFlagsWithRunJobsAsPodUser(t *testing.T) {
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"slurm-job.vk.io/flags": "--uid=9 --gid=9 --time=10"}},
		Spec:       v1.PodSpec{SecurityContext: &v1.PodSecurityContext{RunAsUser: int64Ptr(3000)}},
	}
	flavor := &FlavorResolution{FlavorName: "f", UID: int64Ptr(2000), SlurmFlags: []string{"--partition=p"}}
	build := func(on bool) []string {
		config := SlurmConfig{RunJobsAsPodUser: on, DefaultUID: int64Ptr(1000)}
		return buildSbatchFlags(context.Background(), config, pod, pod.ObjectMeta, ResourceLimits{CPU: 1, Memory: 1024 * 1024}, false, false, flavor, false)
	}

	flags := build(true)
	for _, f := range flags {
		if k := slurmFlagKey(f); k == "--uid" || k == "--gid" {
			t.Errorf("switch on: flags %v still hold %s", flags, f)
		}
	}
	for _, want := range []string{"--partition=p", "--time=10"} {
		if !slices.Contains(flags, want) {
			t.Errorf("switch on: flags %v lost %s", flags, want)
		}
	}

	if flags := build(false); !slices.Contains(flags, "--uid=3000") {
		t.Errorf("switch off: flags %v, want --uid=3000 from runAsUser", flags)
	}
}

// The user a job was submitted as is written next to its JobID, so that after
// a restart scancel and squeue still run as that user.
func TestSubmittedUserSurvivesRestart(t *testing.T) {
	dataRoot := t.TempDir() + "/"
	filesPath := dataRoot + "ns-pod-uid"
	pod := v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns", UID: "pod-uid"}}
	jids := map[string]*JidStruct{}
	alice := &User{Name: "alice", UID: 1500, GID: 1500}
	if _, err := handleJidAndPodUid(context.Background(), pod, &jids, "Submitted batch job 42", filesPath, filesPath, alice); err != nil {
		t.Fatal(err)
	}
	if got := jids["pod-uid"].User; got != "alice" {
		t.Fatalf("JIDs entry User = %q, want alice", got)
	}

	restarted := map[string]*JidStruct{}
	h := &SidecarHandler{Config: SlurmConfig{DataRootFolder: dataRoot}, JIDs: &restarted, Ctx: context.Background()}
	if err := h.LoadJIDs(); err != nil {
		t.Fatal(err)
	}
	if e := restarted["pod-uid"]; e == nil || e.JID != "42" || e.User != "alice" {
		t.Fatalf("after LoadJIDs entry = %+v, want JID 42 and User alice", e)
	}
}

// The tests below really switch users, so they only run as root: do that only in
// a throwaway container, never on a real system (see requireRoot).

func TestSetCommandUserRunsAsUser(t *testing.T) {
	requireRoot(t)
	cmd := exec.CommandContext(context.Background(), "/bin/bash", "-c", "id -u; id -G; echo $HOME")
	setCommandUser(cmd, &nobody)
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	if want := "65534\n65534\n/nonexistent\n"; string(out) != want {
		t.Fatalf("command printed %q, want %q", out, want)
	}
}

// With the switch on, /create runs sbatch as the pod's user and records that
// user for the job.
func TestSubmitHandlerRunsSbatchAsUser(t *testing.T) {
	requireRoot(t)
	user := nobody
	user.Home = homeOf(t, user)
	stubUserLookup(t, map[string]User{"nobody": user}, nil)
	shared := openDir(t)
	sbatch := filepath.Join(shared, "sbatch")
	ranAs := filepath.Join(shared, "ran-as")
	if err := os.WriteFile(sbatch, []byte("#!/bin/sh\nid -u > "+ranAs+"\necho 'Submitted batch job 42'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	dataRoot := openDir(t) + "/"
	pod := podWithUserAnnotation("nobody")
	pod.UID = "0a1b2c3d-1111-2222-3333-444455556666"
	pod.Spec.Containers = []v1.Container{{Name: "workload", Image: busyboxImage}}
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
	if got, err := os.ReadFile(ranAs); err != nil || strings.TrimSpace(string(got)) != "65534" {
		t.Fatalf("sbatch ran as UID %q (%v), want 65534", got, err)
	}
	if e := jids[string(pod.UID)]; e == nil || e.JID != "42" || e.User != "nobody" {
		t.Fatalf("JIDs entry = %+v, want JID 42 and User nobody", e)
	}
}

// Deleting a pod cancels its job as the user recorded at submission.
func TestScancelRunsAsRecordedUser(t *testing.T) {
	requireRoot(t)
	stubUserLookup(t, map[string]User{"nobody": nobody}, nil)
	shared := openDir(t)
	scancel := filepath.Join(shared, "scancel")
	ranAs := filepath.Join(shared, "ran-as")
	if err := os.WriteFile(scancel, []byte("#!/bin/sh\necho \"$(id -u) $1\" > "+ranAs+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	jids := map[string]*JidStruct{"pod-uid": {PodUID: "pod-uid", PodNamespace: "ns", JID: "42", User: "nobody"}}
	config := SlurmConfig{Scancelpath: scancel, RunJobsAsPodUser: true}
	if _, err := scancelDecideAndRemoveJID(context.Background(), config, "pod-uid", &jids); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(ranAs); err != nil || strings.TrimSpace(string(got)) != "65534 42" {
		t.Fatalf("scancel ran as %q (%v), want UID 65534 cancelling job 42", got, err)
	}
}
