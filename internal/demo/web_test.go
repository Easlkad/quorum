package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/raft"
)

const token = "secret"

// fakeAdmin stands in for a supervisor: it records kills and reports a
// running process.
type fakeAdmin struct {
	mu     sync.Mutex
	kills  int
	refuse bool
	auth   []string
}

func (f *fakeAdmin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/kill":
		if f.refuse {
			http.Error(w, "not running", http.StatusConflict)
			return
		}
		f.kills++
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/process":
		json.NewEncoder(w).Encode(cluster.ProcessStatus{State: "running", PID: 1})
	default:
		http.NotFound(w, r)
	}
}

type fixture struct {
	t      *testing.T
	nodes  map[raft.ID]*cluster.Node
	admins map[raft.ID]*fakeAdmin
	demo   *Server
	srv    *httptest.Server
}

// newFixture runs a real three-node cluster in this process, fake
// supervisors and the demo in front of them.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, nodes: map[raft.ID]*cluster.Node{}, admins: map[raft.ID]*fakeAdmin{}}
	peers, adminURLs := map[raft.ID]string{}, map[raft.ID]string{}
	listeners := map[raft.ID]net.Listener{}
	for i := 1; i <= 3; i++ {
		id := raft.ID(i)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = l
		peers[id] = "http://" + l.Addr().String()
		f.admins[id] = &fakeAdmin{}
		a := httptest.NewServer(f.admins[id])
		t.Cleanup(a.Close)
		adminURLs[id] = a.URL
	}
	dir := t.TempDir()
	for id, l := range listeners {
		n, err := cluster.Start(cluster.Config{ID: id, Peers: peers, Dir: filepath.Join(dir, fmt.Sprint(id)), Token: token,
			Tick: 10 * time.Millisecond, NoSync: true, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		f.nodes[id] = n
		srv := &http.Server{Handler: n.Handler()}
		go srv.Serve(l)
		t.Cleanup(func() { srv.Close(); n.Stop() })
	}
	f.demo = New(Options{Nodes: peers, Admins: adminURLs, Token: token, Cooldown: time.Minute, IsolateFor: 300 * time.Millisecond,
		Logger: slog.New(slog.DiscardHandler)})
	f.srv = httptest.NewServer(f.demo.Handler())
	t.Cleanup(f.srv.Close)
	return f
}

// settle polls until the view knows a leader.
func (f *fixture) settle() Snapshot {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.demo.view.poll(context.Background())
		if s := f.demo.view.snapshot(0); s.Leader != raft.None {
			return s
		}
		time.Sleep(20 * time.Millisecond)
	}
	f.t.Fatal("the view found no leader")
	return Snapshot{}
}

func (f *fixture) post(path string, form url.Values, header ...string) (*http.Response, Result) {
	f.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, f.srv.URL+path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := noRedirect.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	var r Result
	json.NewDecoder(resp.Body).Decode(&r)
	return resp, r
}

var noRedirect = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func TestWriteAndRead(t *testing.T) {
	f := newFixture(t)
	f.settle()
	resp, r := f.post("/write", url.Values{"key": {"apple"}, "value": {"red fruit"}})
	if resp.StatusCode != http.StatusOK || !r.OK || r.Node == raft.None {
		t.Fatalf("write: %d %+v", resp.StatusCode, r)
	}
	resp, r = f.post("/read", url.Values{"key": {"apple"}})
	if resp.StatusCode != http.StatusOK || !r.Found || r.Value != "red fruit" {
		t.Fatalf("read: %d %+v", resp.StatusCode, r)
	}
	resp, r = f.post("/read", url.Values{"key": {"mango"}})
	if !r.OK || r.Found {
		t.Fatalf("read of an unset key: %d %+v", resp.StatusCode, r)
	}
	// Every replica's copy shows up in the view.
	deadline := time.Now().Add(3 * time.Second)
	for {
		f.demo.view.poll(context.Background())
		all := true
		for _, n := range f.demo.view.snapshot(0).Nodes {
			all = all && n.Status.Data["apple"] == "red fruit"
		}
		if all {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicas in the view: %+v", f.demo.view.snapshot(0).Nodes)
		}
		time.Sleep(20 * time.Millisecond)
	}
	events := f.demo.view.snapshot(0).Events
	if !strings.Contains(events[len(events)-1].Text, "mango is not set") {
		t.Fatalf("last event: %+v", events[len(events)-1])
	}
}

func TestRejectsBadInput(t *testing.T) {
	f := newFixture(t)
	for name, form := range map[string]url.Values{
		"unknown key":   {"key": {"kiwi"}, "value": {"x"}},
		"empty value":   {"key": {"apple"}, "value": {""}},
		"long value":    {"key": {"apple"}, "value": {strings.Repeat("a", 25)}},
		"markup":        {"key": {"apple"}, "value": {"<b>hi</b>"}},
		"upper case":    {"key": {"apple"}, "value": {"Hello"}},
		"url-ish value": {"key": {"apple"}, "value": {"evil.example/x"}},
	} {
		if resp, _ := f.post("/write", form); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status %d", name, resp.StatusCode)
		}
	}
	if resp, _ := f.post("/kill", url.Values{"node": {"9"}}); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("unknown node: status %d", resp.StatusCode)
	}
	if resp, _ := f.post("/kill", url.Values{"node": {"1"}}, "Origin", "https://evil.example"); resp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-origin kill: status %d", resp.StatusCode)
	}
	if resp, _ := f.post("/kill", url.Values{"node": {"1"}}, "Sec-Fetch-Site", "cross-site"); resp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-site kill: status %d", resp.StatusCode)
	}
	if n := f.admins[1].kills; n != 0 {
		t.Errorf("%d kills went through", n)
	}
}

func TestKillUnderCooldown(t *testing.T) {
	f := newFixture(t)
	// This test sends more kills than one visitor may.
	f.demo.chaosLimit.burst, f.demo.chaosLimit.rate = 100, 100
	s := f.settle()
	// A kill the supervisor refuses does not start the cooldown.
	f.admins[s.Leader].refuse = true
	if resp, _ := f.post("/kill", url.Values{"node": {fmt.Sprint(s.Leader)}}); resp.StatusCode != http.StatusConflict {
		t.Fatalf("refused kill: status %d", resp.StatusCode)
	}
	f.admins[s.Leader].refuse = false
	resp, r := f.post("/kill", url.Values{"node": {fmt.Sprint(s.Leader)}})
	if resp.StatusCode != http.StatusOK || !r.OK {
		t.Fatalf("kill: %d %+v", resp.StatusCode, r)
	}
	if f.admins[s.Leader].kills != 1 || f.admins[s.Leader].auth[len(f.admins[s.Leader].auth)-1] != "Bearer "+token {
		t.Fatalf("supervisor saw %d kills, auth %q", f.admins[s.Leader].kills, f.admins[s.Leader].auth)
	}
	events := f.demo.view.snapshot(0).Events
	if last := events[len(events)-1].Text; !strings.Contains(last, "(the leader)") {
		t.Fatalf("kill event: %q", last)
	}
	// Everyone shares the cooldown, for kills and cuts alike.
	for _, path := range []string{"/kill", "/isolate"} {
		if resp, _ := f.post(path, url.Values{"node": {"2"}}); resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("%s during cooldown: status %d", path, resp.StatusCode)
		}
	}
	var st State
	get(t, f.srv.URL+"/api/state", &st)
	if st.CooldownUntil <= time.Now().UnixMilli() {
		t.Fatalf("cooldown until %d", st.CooldownUntil)
	}
	// Without JavaScript the form post redirects back.
	req, _ := http.NewRequest(http.MethodPost, f.srv.URL+"/kill", strings.NewReader("node=2"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := noRedirect.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/?e=cooldown" {
		t.Fatalf("form post: %d to %q", resp.StatusCode, resp.Header.Get("Location"))
	}
}

func TestIsolate(t *testing.T) {
	f := newFixture(t)
	s := f.settle()
	resp, r := f.post("/isolate", url.Values{"node": {fmt.Sprint(s.Leader)}})
	if resp.StatusCode != http.StatusOK || !r.OK {
		t.Fatalf("isolate: %d %+v", resp.StatusCode, r)
	}
	if st := f.nodes[s.Leader].Status(); st.ID != s.Leader {
		t.Fatal("bad fixture")
	}
	// The cut node's messages arrive marked dropped, and the view logs the
	// heal and the catch-up.
	deadline := time.Now().Add(5 * time.Second)
	var since uint64
	dropped, healed := false, false
	for time.Now().Before(deadline) && !(dropped && healed) {
		f.demo.view.poll(context.Background())
		snap := f.demo.view.snapshot(since)
		since = snap.Next
		for _, m := range snap.Messages {
			dropped = dropped || m.Dropped && m.From == s.Leader
		}
		for _, e := range snap.Events {
			healed = healed || strings.Contains(e.Text, fmt.Sprintf("node %d can reach its peers again", s.Leader))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !dropped || !healed {
		t.Fatalf("dropped %v, healed %v; events %+v", dropped, healed, f.demo.view.snapshot(0).Events)
	}
}

func TestPageAndHeaders(t *testing.T) {
	f := newFixture(t)
	f.settle()
	resp, err := http.Get(f.srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if csp := resp.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") || !strings.Contains(csp, "frame-ancestors 'none'") {
		t.Fatalf("CSP %q", csp)
	}
	for _, want := range []string{`class="vertex" data-node="1"`, `data-node="3"`, `<option>mango</option>`, `action="/kill"`} {
		if !strings.Contains(string(body), want) {
			t.Errorf("page lacks %s", want)
		}
	}
	for _, path := range []string{"/static/demo.js", "/static/quorum.css", "/static/favicon.svg", "/healthz"} {
		resp, err := http.Get(f.srv.URL + path)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Errorf("%s: %v %v", path, err, resp.Status)
		}
		resp.Body.Close()
	}
}

func get(t *testing.T, u string, out any) {
	t.Helper()
	resp, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	json.NewDecoder(resp.Body).Decode(out)
}

// fold turns what the poller sees into the log: a node going down, coming
// back from disk and catching up.
func TestFoldEvents(t *testing.T) {
	v := newView(map[raft.ID]string{1: "", 2: ""}, map[raft.ID]string{1: "", 2: ""}, "")
	now := time.Now()
	up := func(id raft.ID, state string, term, applied, commit uint64, lead raft.ID, started int64) polled {
		return polled{id: id, up: true, procOK: true, process: cluster.ProcessStatus{State: "running"},
			status: cluster.StatusReply{Status: cluster.Status{ID: id, State: state, Term: term, Lead: lead,
				Applied: applied, Commit: commit, LastIndex: commit, Started: started}}}
	}
	v.fold([]polled{up(1, "leader", 1, 5, 5, 1, 100), up(2, "follower", 1, 5, 5, 1, 100)}, now)
	v.fold([]polled{up(1, "leader", 1, 9, 9, 1, 100), {id: 2, procOK: true, process: cluster.ProcessStatus{State: "killed"}}}, now)
	v.fold([]polled{up(1, "leader", 1, 9, 9, 1, 100), up(2, "follower", 1, 5, 5, raft.None, 200)}, now)
	if v.state[2].Behind != true {
		t.Fatal("restarted node not behind")
	}
	v.fold([]polled{up(1, "leader", 1, 9, 9, 1, 100), up(2, "follower", 1, 9, 9, 1, 200)}, now)
	var kinds []string
	for _, e := range v.events {
		kinds = append(kinds, e.Kind)
	}
	if got := strings.Join(kinds, ","); got != "leader,down,restart,caught-up" {
		t.Fatalf("events %s: %+v", got, v.events)
	}
	if v.state[2].Behind {
		t.Fatal("caught-up node still behind")
	}
}

func TestLimiter(t *testing.T) {
	l := newLimiter(3, 1000)
	for i := range 3 {
		if !l.allow("a") {
			t.Fatalf("request %d refused", i)
		}
	}
	if l.allow("a") {
		t.Fatal("burst exceeded")
	}
	if !l.allow("b") {
		t.Fatal("another key shares the bucket")
	}
	time.Sleep(5 * time.Millisecond)
	if !l.allow("a") {
		t.Fatal("bucket did not refill")
	}
}
