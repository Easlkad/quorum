package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
)

// The test binary doubles as the quorum binary: started with QUORUM_TEST_MAIN
// set it runs main with the arguments after "--".
func TestMain(m *testing.M) {
	if os.Getenv("QUORUM_TEST_MAIN") == "1" {
		i := 0
		for i < len(os.Args) && os.Args[i] != "--" {
			i++
		}
		os.Args = append([]string{"quorum"}, os.Args[i+1:]...)
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type proc struct {
	t    *testing.T
	args []string
	log  *os.File
	cmd  *exec.Cmd
}

func (p *proc) start() {
	p.t.Helper()
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^$", "--"}, p.args...)...)
	cmd.Env = append(os.Environ(), "QUORUM_TEST_MAIN=1", "QUORUM_TOKEN=secret")
	cmd.Stdout, cmd.Stderr = p.log, p.log
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	p.cmd = cmd
}

// kill ends the process at once, like a crash: no shutdown runs.
func (p *proc) kill() {
	if p.cmd != nil {
		p.cmd.Process.Kill()
		p.cmd.Wait()
		p.cmd = nil
	}
}

func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var ls []net.Listener
	var out []string
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

// Three real processes: kill -9 the leader, see another take over with every
// write intact, bring the dead one back and see it catch up from its disk and
// the new leader.
func TestKillLeaderProcess(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes")
	}
	dir := t.TempDir()
	addrs := freeAddrs(t, 3)
	peers := map[raft.ID]string{}
	var spec []string
	for i, a := range addrs {
		peers[raft.ID(i+1)] = "http://" + a
		spec = append(spec, fmt.Sprintf("%d=http://%s", i+1, a))
	}
	procs := map[raft.ID]*proc{}
	for id := range peers {
		log, err := os.Create(filepath.Join(dir, fmt.Sprintf("node%d.log", id)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { log.Close() })
		p := &proc{t: t, log: log, args: []string{
			"-id", fmt.Sprint(id), "-peers", strings.Join(spec, ","), "-listen", addrs[id-1],
			"-data", filepath.Join(dir, fmt.Sprint(id)), "-tick", "20ms", "-snapshot-every", "16",
		}}
		procs[id] = p
		p.start()
		t.Cleanup(p.kill)
	}
	defer func() {
		if t.Failed() {
			for id := range procs {
				b, _ := os.ReadFile(filepath.Join(dir, fmt.Sprintf("node%d.log", id)))
				t.Logf("node %d log:\n%s", id, b)
			}
		}
	}()

	cl := cluster.NewClient(peers, "secret")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 50 {
		if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: fmt.Sprintf("k%d", i), Value: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	lead := waitFor(t, cl, peers, func(sts map[raft.ID]cluster.Status) (raft.ID, bool) {
		for id, st := range sts {
			if st.State == "leader" {
				return id, true
			}
		}
		return raft.None, false
	})
	before, _ := cl.Status(ctx, lead)
	procs[lead].kill()

	newLead := waitFor(t, cl, peers, func(sts map[raft.ID]cluster.Status) (raft.ID, bool) {
		for id, st := range sts {
			if st.State == "leader" && st.Term > before.Term {
				return id, true
			}
		}
		return raft.None, false
	})
	for i := range 50 {
		res, err := cl.Do(ctx, kv.Op{Kind: kv.Get, Key: fmt.Sprintf("k%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		if !res.Found || res.Value != fmt.Sprint(i) {
			t.Fatalf("k%d = %+v after the leader died, want %d", i, res, i)
		}
	}
	for i := 50; i < 60; i++ {
		if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: fmt.Sprintf("k%d", i), Value: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}

	procs[lead].start()
	waitFor(t, cl, peers, func(sts map[raft.ID]cluster.Status) (raft.ID, bool) {
		back, ok := sts[lead]
		l := sts[newLead]
		return lead, ok && back.Applied == l.Commit && back.Keys == 60 && back.Lead != raft.None
	})
	t.Logf("leader %d killed in term %d; node %d took over; node %d caught up", lead, before.Term, newLead, lead)
}

// waitFor polls every node's status until cond holds.
func waitFor(t *testing.T, cl *cluster.Client, peers map[raft.ID]string, cond func(map[raft.ID]cluster.Status) (raft.ID, bool)) raft.ID {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		sts := map[raft.ID]cluster.Status{}
		for id := range peers {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			if st, err := cl.Status(ctx, id); err == nil {
				sts[id] = st
			}
			cancel()
		}
		if id, ok := cond(sts); ok {
			return id
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in 10s")
	return raft.None
}

func TestParsePeers(t *testing.T) {
	got, err := parsePeers("1=http://a:1, 2=http://b:2/")
	if err != nil || len(got) != 2 || got[2] != "http://b:2" {
		t.Fatalf("parsePeers = %v, %v", got, err)
	}
	for _, bad := range []string{"", "1", "0=http://a", "x=http://a", "1=a:1", "1=http://a,1=http://b"} {
		if _, err := parsePeers(bad); err == nil {
			t.Errorf("parsePeers(%q) succeeded", bad)
		}
	}
}

// The supervisor kills its node on request, keeps it down for the kill
// delay and starts it again from its disk.
func TestSupervisorKillAndRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes")
	}
	dir := t.TempDir()
	addrs := freeAddrs(t, 2)
	node, admin := "http://"+addrs[0], "http://"+addrs[1]
	log, err := os.Create(filepath.Join(dir, "supervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	p := &proc{t: t, log: log, args: []string{
		"supervise", "-admin", addrs[1], "-kill-delay", "300ms", "--", "-test.run=^$", "--",
		"-id", "1", "-peers", "1=" + node, "-listen", addrs[0], "-data", filepath.Join(dir, "data"), "-tick", "20ms",
	}}
	p.start()
	var pids []int
	t.Cleanup(func() {
		p.kill()
		// Killing the supervisor leaves its child running on Windows.
		for _, pid := range pids {
			if child, err := os.FindProcess(pid); err == nil {
				child.Kill()
			}
		}
	})
	defer func() {
		if t.Failed() {
			b, _ := os.ReadFile(filepath.Join(dir, "supervisor.log"))
			t.Logf("log:\n%s", b)
		}
	}()

	process := func() cluster.ProcessStatus {
		var st cluster.ProcessStatus
		if code := call(t, admin, http.MethodGet, "/process", "secret", &st); code != http.StatusOK {
			return cluster.ProcessStatus{}
		}
		return st
	}
	waitProcess := func(what string, ok func(cluster.ProcessStatus) bool) cluster.ProcessStatus {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if st := process(); ok(st) {
				return st
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("supervisor: %s: last %+v", what, process())
		return cluster.ProcessStatus{}
	}

	first := waitProcess("node never ran", func(st cluster.ProcessStatus) bool { return st.State == "running" })
	pids = append(pids, first.PID)
	cl := cluster.NewClient(map[raft.ID]string{1: node}, "secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: "k", Value: "kept"}); err != nil {
		t.Fatal(err)
	}

	if code := call(t, admin, http.MethodPost, "/kill", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("kill without token: %d", code)
	}
	if code := call(t, admin, http.MethodGet, "/healthz", "", nil); code != http.StatusOK {
		t.Fatalf("healthz: %d", code)
	}
	if code := call(t, admin, http.MethodPost, "/kill", "secret", nil); code != http.StatusNoContent {
		t.Fatalf("kill: %d", code)
	}
	if code := call(t, admin, http.MethodPost, "/kill", "secret", nil); code != http.StatusConflict {
		t.Fatalf("second kill: %d", code)
	}
	down := waitProcess("node not reported killed", func(st cluster.ProcessStatus) bool { return st.State == "killed" })
	if down.RestartAt <= down.Since {
		t.Fatalf("killed node has no restart time: %+v", down)
	}
	back := waitProcess("node not restarted", func(st cluster.ProcessStatus) bool { return st.State == "running" && st.Restarts == 1 })
	pids = append(pids, back.PID)
	if back.PID == first.PID {
		t.Fatalf("same PID %d after restart", back.PID)
	}
	res, err := cl.Do(ctx, kv.Op{Kind: kv.Get, Key: "k"})
	if err != nil || res.Value != "kept" {
		t.Fatalf("after restart k = %+v, %v", res, err)
	}
}

// call sends a request and decodes a 200 answer into out, if not nil.
func call(t *testing.T, base, method, path, token string, out any) int {
	t.Helper()
	req, _ := http.NewRequest(method, base+path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode == http.StatusOK {
		json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}
