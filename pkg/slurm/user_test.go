package slurm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	commonIL "github.com/interlink-hq/interlink/pkg/interlink"
)

// stubUserLookup puts stand-ins for getent and id in place for one test, so
// that lookupUserByName finds exactly users. With lookupErr set, getent fails
// and writes it to stderr, as when sssd is down.
func stubUserLookup(t *testing.T, users map[string]User, lookupErr error) {
	t.Helper()
	dir := t.TempDir()
	var getent, id strings.Builder
	getent.WriteString("#!/bin/sh\n")
	if lookupErr != nil {
		getent.WriteString("echo '" + lookupErr.Error() + "' >&2\nexit 1\n")
	}
	getent.WriteString("case \"$2\" in\n")
	id.WriteString("#!/bin/sh\ncase \"$2\" in\n")
	for name, u := range users {
		fmt.Fprintf(&getent, "%s) echo '%s:x:%d:%d::%s:/bin/sh' ;;\n", name, name, u.UID, u.GID, u.Home)
		groups := make([]string, len(u.Groups))
		for i, g := range u.Groups {
			groups[i] = strconv.FormatUint(uint64(g), 10)
		}
		fmt.Fprintf(&id, "%s) echo '%s' ;;\n", name, strings.Join(groups, " "))
	}
	getent.WriteString("*) exit 2 ;;\nesac\n")
	id.WriteString("*) exit 1 ;;\nesac\n")
	for path, script := range map[string]string{dir + "/getent": getent.String(), dir + "/id": id.String()} {
		if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	origGetent, origID := getentCommand, idCommand
	t.Cleanup(func() { getentCommand, idCommand = origGetent, origID })
	getentCommand, idCommand = dir+"/getent", dir+"/id"
}

// podWithUserAnnotation is a pod whose UserAnnotation is user; none when user is "".
func podWithUserAnnotation(user string) v1.Pod {
	pod := v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}}
	if user != "" {
		pod.Annotations = map[string]string{UserAnnotation: user}
	}
	return pod
}

func TestResolvePodUser(t *testing.T) {
	users := map[string]User{
		"alice":   {Name: "alice", UID: 1500, GID: 1500, Groups: []uint32{1500, 4000}, Home: "/home/alice"},
		"svc":     {Name: "svc", UID: 999, GID: 999, Groups: []uint32{999}, Home: "/var/lib/svc"},
		"j.doe-2": {Name: "j.doe-2", UID: 2000, GID: 2000, Groups: []uint32{2000}, Home: "/home/j.doe-2"},
	}
	on := SlurmConfig{RunJobsAsPodUser: true}
	tests := []struct {
		name       string
		config     SlurmConfig
		user       string
		runAsUser  *int64
		lookupErr  error
		wantUID    uint32
		wantErr    string
		podAtFault bool
	}{
		{name: "switch off ignores the annotation", config: SlurmConfig{}, user: "nobody-here"},
		{name: "known user", config: on, user: "alice", wantUID: 1500},
		{name: "dots and dashes in the name", config: on, user: "j.doe-2", wantUID: 2000},
		{name: "runAsUser plays no part", config: on, user: "alice", runAsUser: int64Ptr(3000), wantUID: 1500},
		{name: "no annotation", config: on, wantErr: "no slurm-job.vk.io/user annotation", podAtFault: true},
		{name: "no annotation even with runAsUser", config: on, runAsUser: int64Ptr(1500), wantErr: "no slurm-job.vk.io/user annotation", podAtFault: true},
		{name: "numeric value is not a user name", config: on, user: "1500", wantErr: "not a user name", podAtFault: true},
		{name: "option-like value", config: on, user: "-s", wantErr: "not a user name", podAtFault: true},
		{name: "value with a colon", config: on, user: "alice:x", wantErr: "not a user name", podAtFault: true},
		{name: "unknown user", config: on, user: "bob", wantErr: `no user "bob"`, podAtFault: true},
		{name: "UID below default MinUID", config: on, user: "svc", wantErr: "UID 999, below MinUID 1000", podAtFault: true},
		{name: "UID below configured MinUID", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(2000)}, user: "alice", wantErr: "below MinUID 2000", podAtFault: true},
		{name: "MinUID set to 0", config: SlurmConfig{RunJobsAsPodUser: true, MinUID: int64Ptr(0)}, user: "svc", wantUID: 999},
		{name: "lookup fails", config: on, user: "alice", lookupErr: errors.New("sssd down"), wantErr: "sssd down"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubUserLookup(t, users, tt.lookupErr)
			pod := podWithUserAnnotation(tt.user)
			if tt.runAsUser != nil {
				pod.Spec.SecurityContext = &v1.PodSecurityContext{RunAsUser: tt.runAsUser}
			}
			u, err := resolvePodUser(context.Background(), tt.config, pod)
			if tt.wantErr != "" {
				var rejection *resolvePodUserError
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || !errors.As(err, &rejection) || rejection.podAtFault != tt.podAtFault {
					t.Fatalf("resolvePodUser() err = %v, want %q (podAtFault %v)", err, tt.wantErr, tt.podAtFault)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolvePodUser() err = %v", err)
			}
			if tt.wantUID == 0 {
				if u != nil {
					t.Fatalf("resolvePodUser() = %+v, want nil", u)
				}
				return
			}
			if u == nil || u.Name != tt.user || u.UID != tt.wantUID {
				t.Fatalf("resolvePodUser() = %+v, want %s with UID %d", u, tt.user, tt.wantUID)
			}
			if want := users[tt.user]; u.GID != want.GID || u.Home != want.Home || !slices.Equal(u.Groups, want.Groups) {
				t.Fatalf("resolvePodUser() = %+v, want GID, home and groups of %+v", u, want)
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
	for _, badEntry := range []string{"", "alice:x:1500:1501", "alice:x:abc:1501:g:/h:/s", "alice:x:1500:-1:g:/h:/s", ":x:1500:1501:g:/h:/s"} {
		if _, err := parsePasswdLine(badEntry); err == nil {
			t.Errorf("parsePasswdLine(%q) accepted a bad entry", badEntry)
		}
	}
}

// With the switch on, /create refuses a pod whose user does not exist
// before writing anything or running sbatch.
func TestSubmitHandlerRefusesUnknownUser(t *testing.T) {
	stubUserLookup(t, nil, nil)
	ran := filepath.Join(t.TempDir(), "ran")
	sbatch := filepath.Join(t.TempDir(), "sbatch")
	if err := os.WriteFile(sbatch, []byte("#!/bin/sh\ntouch "+ran+"\necho 'Submitted batch job 42'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	dataRoot := t.TempDir() + "/"
	pod := podWithUserAnnotation("bob")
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

// Against the host's real getent and id, which find root on any Linux host.
func TestLookupUserByNameOnHost(t *testing.T) {
	if _, err := exec.LookPath("getent"); err != nil {
		t.Skip("getent not installed")
	}
	u, err := lookupUserByName(context.Background(), "root")
	if err != nil {
		t.Fatal(err)
	}
	if u.Name != "root" || u.UID != 0 || u.GID != 0 || len(u.Groups) == 0 {
		t.Fatalf("lookupUserByName(root) = %+v", u)
	}
	if _, err := lookupUserByName(context.Background(), "no_such_user_x9"); !errors.Is(err, errUserNotFound) {
		t.Fatalf("lookupUserByName(unknown) err = %v, want errUserNotFound", err)
	}
}
