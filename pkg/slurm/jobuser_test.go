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
func fakeUsers(t *testing.T, users map[string]JobUser, lookupErr error) {
	t.Helper()
	orig := lookupJobUser
	t.Cleanup(func() { lookupJobUser = orig })
	lookupJobUser = func(_ context.Context, name string) (JobUser, error) {
		if lookupErr != nil {
			return JobUser{}, lookupErr
		}
		u, ok := users[name]
		if !ok {
			return JobUser{}, errUnknownUser
		}
		return u, nil
	}
}

// podForUser is a pod whose JobUserAnnotation is user; none when user is "".
func podForUser(user string) v1.Pod {
	pod := v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}}
	if user != "" {
		pod.Annotations = map[string]string{JobUserAnnotation: user}
	}
	return pod
}

func TestJobUserFor(t *testing.T) {
	users := map[string]JobUser{
		"alice":   {Name: "alice", UID: 1500, GID: 1500, Groups: []uint32{1500, 4000}, Home: "/home/alice"},
		"svc":     {Name: "svc", UID: 999, GID: 999, Groups: []uint32{999}, Home: "/var/lib/svc"},
		"j.doe-2": {Name: "j.doe-2", UID: 2000, GID: 2000, Groups: []uint32{2000}, Home: "/home/j.doe-2"},
	}
	on := SlurmConfig{RunJobsAsPodUser: true}
	tests := []struct {
		name      string
		config    SlurmConfig
		user      string
		runAsUser *int64
		lookupErr error
		wantUID   uint32
		wantErr   string
		badReq    bool
	}{
		{name: "switch off ignores the annotation", config: SlurmConfig{}, user: "nobody-here"},
		{name: "known user", config: on, user: "alice", wantUID: 1500},
		{name: "dots and dashes in the name", config: on, user: "j.doe-2", wantUID: 2000},
		{name: "runAsUser plays no part", config: on, user: "alice", runAsUser: int64Ptr(3000), wantUID: 1500},
		{name: "no annotation", config: on, wantErr: "no slurm-job.vk.io/job-user annotation", badReq: true},
		{name: "no annotation even with runAsUser", config: on, runAsUser: int64Ptr(1500), wantErr: "no slurm-job.vk.io/job-user annotation", badReq: true},
		{name: "numeric value is not a user name", config: on, user: "1500", wantErr: "not a user name", badReq: true},
		{name: "option-like value", config: on, user: "-s", wantErr: "not a user name", badReq: true},
		{name: "value with a colon", config: on, user: "alice:x", wantErr: "not a user name", badReq: true},
		{name: "unknown user", config: on, user: "bob", wantErr: `no user "bob"`, badReq: true},
		{name: "UID below default MinUID", config: on, user: "svc", wantErr: "UID 999, below MinUID 1000", badReq: true},
		{name: "UID below configured MinUID", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(2000)}, user: "alice", wantErr: "below MinUID 2000", badReq: true},
		{name: "MinUID set to 0", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(0)}, user: "svc", wantUID: 999},
		{name: "lookup fails", config: on, user: "alice", lookupErr: errors.New("sssd down"), wantErr: "sssd down"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeUsers(t, users, tt.lookupErr)
			pod := podForUser(tt.user)
			if tt.runAsUser != nil {
				pod.Spec.SecurityContext = &v1.PodSecurityContext{RunAsUser: tt.runAsUser}
			}
			u, err := jobUserFor(context.Background(), tt.config, pod)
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
			if tt.wantUID == 0 {
				if u != nil {
					t.Fatalf("jobUserFor() = %+v, want nil", u)
				}
				return
			}
			if u == nil || u.Name != tt.user || u.UID != tt.wantUID {
				t.Fatalf("jobUserFor() = %+v, want %s with UID %d", u, tt.user, tt.wantUID)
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

// With the switch on, /create refuses a pod whose user does not exist
// before writing anything or running sbatch.
func TestSubmitHandlerRefusesUnknownUser(t *testing.T) {
	fakeUsers(t, nil, nil)
	ran := filepath.Join(t.TempDir(), "ran")
	sbatch := filepath.Join(t.TempDir(), "sbatch")
	if err := os.WriteFile(sbatch, []byte("#!/bin/sh\ntouch "+ran+"\necho 'Submitted batch job 42'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	dataRoot := t.TempDir() + "/"
	pod := podForUser("bob")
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

	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `no user "bob"`) {
		t.Fatalf("SubmitHandler() code = %d, body %q; want 400 no user bob", rec.Code, rec.Body.String())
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
	u, err := lookupUserNSS(context.Background(), "root")
	if err != nil {
		t.Fatal(err)
	}
	if u.Name != "root" || u.UID != 0 || u.GID != 0 || len(u.Groups) == 0 {
		t.Fatalf("lookupUserNSS(root) = %+v", u)
	}
	if _, err := lookupUserNSS(context.Background(), "no_such_user_x9"); !errors.Is(err, errUnknownUser) {
		t.Fatalf("lookupUserNSS(unknown) err = %v, want errUnknownUser", err)
	}
}
