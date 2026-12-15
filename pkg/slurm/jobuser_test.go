package slurm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	commonIL "github.com/interlink-hq/interlink/pkg/interlink"
)

// fakeUsers replaces the NSS lookup with a fixed set of users for one test.
func fakeUsers(t *testing.T, users map[int64]JobUser, lookupErr error) {
	t.Helper()
	orig := lookupJobUser
	t.Cleanup(func() { lookupJobUser = orig })
	lookupJobUser = func(_ context.Context, uid int64) (JobUser, error) {
		if lookupErr != nil {
			return JobUser{}, lookupErr
		}
		u, ok := users[uid]
		if !ok {
			return JobUser{}, errUnknownUser
		}
		return u, nil
	}
}

func podRunningAs(uid *int64) v1.Pod {
	pod := v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}}
	if uid != nil {
		pod.Spec.SecurityContext = &v1.PodSecurityContext{RunAsUser: uid}
	}
	return pod
}

func TestResolveJobUID(t *testing.T) {
	neg := int64(-5)
	tests := []struct {
		name   string
		def    *int64
		flavor *int64
		pod    *int64
		want   *int64
	}{
		{name: "none"},
		{name: "default", def: int64Ptr(1000), want: int64Ptr(1000)},
		{name: "flavor over default", def: int64Ptr(1000), flavor: int64Ptr(2000), want: int64Ptr(2000)},
		{name: "pod over flavor", def: int64Ptr(1000), flavor: int64Ptr(2000), pod: int64Ptr(3000), want: int64Ptr(3000)},
		{name: "negative runAsUser ignored", flavor: int64Ptr(2000), pod: &neg, want: int64Ptr(2000)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var fl *FlavorResolution
			if tt.flavor != nil {
				fl = &FlavorResolution{UID: tt.flavor}
			}
			got := resolveJobUID(SlurmConfig{DefaultUID: tt.def}, podRunningAs(tt.pod), fl)
			if (got == nil) != (tt.want == nil) || (got != nil && *got != *tt.want) {
				t.Fatalf("resolveJobUID() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestJobUserFor(t *testing.T) {
	alice := JobUser{Name: "alice", UID: 1500, GID: 1500, Groups: []uint32{1500, 4000}, Home: "/home/alice"}
	tests := []struct {
		name      string
		config    SlurmConfig
		uid       *int64
		lookupErr error
		wantUser  string
		wantErr   string
		badReq    bool
	}{
		{name: "switch off ignores everything", config: SlurmConfig{}, uid: int64Ptr(5)},
		{name: "known user", config: SlurmConfig{RunJobsAsPodUser: true}, uid: int64Ptr(1500), wantUser: "alice"},
		{name: "no UID", config: SlurmConfig{RunJobsAsPodUser: true}, wantErr: "has no UID", badReq: true},
		{name: "below default MinUID", config: SlurmConfig{RunJobsAsPodUser: true}, uid: int64Ptr(999), wantErr: "below MinUID 1000", badReq: true},
		{name: "below configured MinUID", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(2000)}, uid: int64Ptr(1500), wantErr: "below MinUID 2000", badReq: true},
		{name: "MinUID set to 0", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(0)}, uid: int64Ptr(1500), wantUser: "alice"},
		{name: "unknown user", config: SlurmConfig{RunJobsAsPodUser: true}, uid: int64Ptr(1600), wantErr: "no user has UID 1600", badReq: true},
		{name: "lookup fails", config: SlurmConfig{RunJobsAsPodUser: true}, uid: int64Ptr(1500), lookupErr: errors.New("sssd down"), wantErr: "sssd down"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeUsers(t, map[int64]JobUser{1500: alice}, tt.lookupErr)
			u, err := jobUserFor(context.Background(), tt.config, podRunningAs(tt.uid), nil)
			if tt.wantErr != "" {
				var jue *jobUserError
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || !errors.As(err, &jue) || jue.badRequest != tt.badReq {
					t.Fatalf("jobUserFor() err = %v, want %q (badRequest %v)", err, tt.wantErr, tt.badReq)
				}
				return
			}
			if err != nil {
				t.Fatalf("jobUserFor() err = %v", err)
			}
			if tt.wantUser == "" {
				if u != nil {
					t.Fatalf("jobUserFor() = %+v, want nil", u)
				}
				return
			}
			if u == nil || u.Name != tt.wantUser {
				t.Fatalf("jobUserFor() = %+v, want %s", u, tt.wantUser)
			}
		})
	}
}

func TestParsePasswdLine(t *testing.T) {
	u, err := parsePasswdLine("alice:x:1500:1501:Alice A:/home/alice:/bin/bash")
	if err != nil {
		t.Fatal(err)
	}
	if u.Name != "alice" || u.UID != 1500 || u.GID != 1501 || u.Home != "/home/alice" {
		t.Fatalf("parsePasswdLine() = %+v", u)
	}
	for _, bad := range []string{"", "alice:x:1500:1501", "alice:x:abc:1501:g:/h:/s", "alice:x:1500:-1:g:/h:/s", ":x:1500:1501:g:/h:/s"} {
		if _, err := parsePasswdLine(bad); err == nil {
			t.Errorf("parsePasswdLine(%q) accepted a bad entry", bad)
		}
	}
}

// With the switch on, /create refuses a pod that cannot run as its own user
// before writing anything or running sbatch.
func TestSubmitHandlerRefusesPodWithoutUser(t *testing.T) {
	fakeUsers(t, nil, nil)
	ran := filepath.Join(t.TempDir(), "ran")
	sbatch := filepath.Join(t.TempDir(), "sbatch")
	if err := os.WriteFile(sbatch, []byte("#!/bin/sh\ntouch "+ran+"\necho 'Submitted batch job 42'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	dataRoot := t.TempDir() + "/"
	pod := podRunningAs(int64Ptr(500))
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

	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "below MinUID") {
		t.Fatalf("SubmitHandler() code = %d, body %q; want 400 below MinUID", rec.Code, rec.Body.String())
	}
	if entries, _ := os.ReadDir(dataRoot); len(entries) != 0 {
		t.Fatalf("refused pod left %d entries in DataRootFolder", len(entries))
	}
	if _, err := os.Stat(ran); err == nil {
		t.Fatal("sbatch ran for a refused pod")
	}
}

// The real lookup goes through getent, which finds root on any Linux host.
func TestLookupUserNSS(t *testing.T) {
	if _, err := exec.LookPath("getent"); err != nil {
		t.Skip("getent not installed")
	}
	u, err := lookupUserNSS(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if u.Name != "root" || u.UID != 0 || len(u.Groups) == 0 {
		t.Fatalf("lookupUserNSS(0) = %+v", u)
	}
	if _, err := lookupUserNSS(context.Background(), 4294967290); !errors.Is(err, errUnknownUser) {
		t.Fatalf("lookupUserNSS(unused UID) err = %v, want errUnknownUser", err)
	}
}
