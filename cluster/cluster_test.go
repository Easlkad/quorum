package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/quorum/internal/lincheck"
	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/quorum/raft"
)

const testToken = "secret"

// testCluster runs nodes in this process behind real HTTP servers. A node
// can be stopped and started again from its directory while its address
// stays the same; meanwhile its server answers 503.
type testCluster struct {
	t     *testing.T
	dir   string
	peers map[raft.ID]string
	mu    sync.Mutex
	nodes map[raft.ID]*Node
}

func newTestCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, dir: t.TempDir(), peers: map[raft.ID]string{}, nodes: map[raft.ID]*Node{}}
	for i := 1; i <= size; i++ {
		id := raft.ID(i)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.peers[id] = "http://" + l.Addr().String()
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c.mu.Lock()
			n := c.nodes[id]
			c.mu.Unlock()
			if n == nil {
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
			n.Handler().ServeHTTP(w, r)
		})}
		go srv.Serve(l)
		t.Cleanup(func() { srv.Close() })
	}
	for id := range c.peers {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.peers {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) start(id raft.ID) {
	c.t.Helper()
	n, err := Start(Config{
		ID: id, Peers: c.peers, Dir: filepath.Join(c.dir, fmt.Sprint(id)), Token: testToken,
		Tick: 10 * time.Millisecond, SnapshotEvery: 16, NoSync: true, Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		c.t.Fatalf("start node %d: %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
}

func (c *testCluster) stop(id raft.ID) {
	c.mu.Lock()
	n := c.nodes[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if n != nil {
		n.Stop()
		if err := n.Err(); err != nil {
			c.t.Errorf("node %d failed: %v", id, err)
		}
	}
}

func (c *testCluster) node(id raft.ID) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// leader waits for a node that leads and that every other running node
// follows.
func (c *testCluster) leader() raft.ID {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var lead raft.ID
		agreed := true
		for id := range c.peers {
			n := c.node(id)
			if n == nil {
				continue
			}
			st := n.Status()
			if st.State == "leader" {
				lead = id
			}
			if st.Lead == raft.None || lead != raft.None && st.Lead != lead {
				agreed = false
			}
		}
		if agreed && lead != raft.None {
			return lead
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader that all running nodes follow")
	return raft.None
}

// converged waits until every node has applied the same last index.
func (c *testCluster) converged() Status {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var sts []Status
	for time.Now().Before(deadline) {
		sts = sts[:0]
		for id := range c.peers {
			sts = append(sts, c.node(id).Status())
		}
		same := true
		for _, st := range sts {
			if st.Applied != st.LastIndex || st.LastIndex != sts[0].LastIndex || st.Keys != sts[0].Keys {
				same = false
			}
		}
		if same {
			return sts[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("nodes did not converge: %+v", sts)
	return Status{}
}

func TestWriteReadAcrossRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	cl := NewClient(c.peers, testToken)
	ctx := context.Background()
	for i := range 40 {
		if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: fmt.Sprintf("k%d", i%10), Value: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	st := c.converged()
	if st.Snapshot == 0 {
		t.Fatalf("no snapshot after %d entries: %+v", st.LastIndex, st)
	}
	// Restart every node: each comes back from its own storage.
	for id := range c.peers {
		c.stop(id)
	}
	for id := range c.peers {
		c.start(id)
	}
	for i := 30; i < 40; i++ {
		res, err := cl.Do(ctx, kv.Op{Kind: kv.Get, Key: fmt.Sprintf("k%d", i%10)})
		if err != nil {
			t.Fatal(err)
		}
		if !res.Found || res.Value != fmt.Sprint(i) {
			t.Fatalf("k%d = %+v after restart, want %d", i%10, res, i)
		}
	}
	if res, _ := cl.Do(ctx, kv.Op{Kind: kv.Delete, Key: "k0"}); !res.Found {
		t.Fatal("delete did not find k0")
	}
	if res, _ := cl.Do(ctx, kv.Op{Kind: kv.Get, Key: "k0"}); res.Found {
		t.Fatal("k0 still there after delete")
	}
}

// Clients keep reading and writing while the leader is stopped and brought
// back again and again; the history must stay linearizable.
func TestLinearizableWhileLeadersStop(t *testing.T) {
	if testing.Short() {
		t.Skip("takes seconds")
	}
	c := newTestCluster(t, 3)
	start := time.Now()
	now := func() int64 { return int64(time.Since(start)) }
	var (
		mu      sync.Mutex
		history []lincheck.KVOp
		done    atomic.Bool
		wg      sync.WaitGroup
	)
	for client := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := NewClient(c.peers, testToken)
			for i := 0; !done.Load(); i++ {
				op := kv.Op{Kind: kv.Get, Key: fmt.Sprintf("k%d", i%3)}
				switch i % 5 {
				case 1, 3:
					op = kv.Op{Kind: kv.Put, Key: op.Key, Value: fmt.Sprintf("%d.%d", client, i)}
				case 4:
					op.Kind = kv.Delete
				}
				call := now()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				res, err := cl.Do(ctx, op)
				cancel()
				h := lincheck.KVOp{Client: uint64(client), Input: op, Output: res, Call: call, Return: now(), Pending: err != nil}
				mu.Lock()
				history = append(history, h)
				mu.Unlock()
			}
		}()
	}
	for range 5 {
		time.Sleep(300 * time.Millisecond)
		l := c.leader()
		c.stop(l)
		time.Sleep(300 * time.Millisecond)
		c.start(l)
	}
	done.Store(true)
	wg.Wait()
	c.converged()

	if len(history) < 100 {
		t.Fatalf("only %d operations", len(history))
	}
	if ok, bad := lincheck.Check(lincheck.KV, history); !ok {
		t.Fatalf("history of %d operations is not linearizable; key %s:\n%s", len(history), bad[0].Input.Key, lincheck.Describe(bad))
	}
	t.Logf("%d operations", len(history))
}

func TestRejectsBadRequests(t *testing.T) {
	c := newTestCluster(t, 1)
	url := c.peers[1]
	for name, tc := range map[string]struct {
		token, path, body string
		want              int
	}{
		"no token":    {"", "/status", "", http.StatusUnauthorized},
		"wrong token": {"nope", "/status", "", http.StatusUnauthorized},
		"bad op":      {testToken, "/kv", `{"client":1,"seq":1,"op":"drop","key":"k"}`, http.StatusBadRequest},
		"no key":      {testToken, "/kv", `{"client":1,"seq":1,"op":"get"}`, http.StatusBadRequest},
		"long key":    {testToken, "/kv", fmt.Sprintf(`{"client":1,"seq":1,"op":"get","key":"%065d"}`, 0), http.StatusBadRequest},
		"get value":   {testToken, "/kv", `{"client":1,"seq":1,"op":"get","key":"k","value":"v"}`, http.StatusBadRequest},
		"no session":  {testToken, "/kv", `{"op":"get","key":"k"}`, http.StatusBadRequest},
		"rsm garbage": {testToken, "/rsm", `{"client":1,"seq":1,"cmd":"AA=="}`, http.StatusBadRequest},
		"rsm no cmd":  {testToken, "/rsm", `{"client":1,"seq":1}`, http.StatusBadRequest},
		"rsm kind":    {testToken, "/rsm", fmt.Sprintf(`{"client":1,"seq":1,"read":true,"cmd":%q}`, kv.EncodeOp(kv.Op{Kind: kv.Put, Key: "k"})), http.StatusBadRequest},
		"rsm long":    {testToken, "/rsm", fmt.Sprintf(`{"client":1,"seq":1,"cmd":"%s"}`, strings.Repeat("A", 4*MaxCommand)), http.StatusBadRequest},
		"bad raft":    {testToken, "/raft", `not gob`, http.StatusBadRequest},
	} {
		method := http.MethodPost
		if tc.body == "" {
			method = http.MethodGet
		}
		req, _ := http.NewRequest(method, url+tc.path, strings.NewReader(tc.body))
		setToken(req, tc.token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: status %d, want %d", name, resp.StatusCode, tc.want)
		}
	}
	// A client gives up at once on a command the service refuses.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := NewClient(c.peers, testToken).Call(ctx, false, []byte{9}); !errors.Is(err, ErrRejected) {
		t.Fatalf("Call(garbage) = %v, want ErrRejected", err)
	}
}

// A node of another service runs its own machine behind POST /rsm and has
// no key-value API.
func TestOtherService(t *testing.T) {
	dir := t.TempDir()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + l.Addr().String()
	n, err := Start(Config{ID: 1, Peers: map[raft.ID]string{1: url}, Dir: dir, Service: Ledger,
		Tick: 10 * time.Millisecond, NoSync: true, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	srv := &http.Server{Handler: n.Handler()}
	go srv.Serve(l)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl := NewClient(map[raft.ID]string{1: url}, "")
	res, err := cl.Call(ctx, false, ledger.EncodeEvents(ledger.Event{Kind: ledger.CreateAccount, Account: ledger.Account{ID: "a"}}))
	if err != nil || !ledger.Succeeded(ledger.DecodeCodes(res)) {
		t.Fatalf("create account: %v, %v", ledger.DecodeCodes(res), err)
	}
	if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: "k", Value: "v"}); !errors.Is(err, ErrRejected) {
		t.Fatalf("key-value put on a ledger = %v, want ErrRejected", err)
	}
	resp, err := http.Post(url+"/kv", "application/json", strings.NewReader(`{"client":1,"seq":1,"op":"get","key":"k"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /kv on a ledger: %s", resp.Status)
	}
	if st := n.Status(); st.Service != "ledger" || st.Applied < 2 {
		t.Fatalf("status %+v", st)
	}
}

// A leader cut off from its peers is replaced; its own messages are marked
// dropped meanwhile, and once healed it follows the new leader and catches
// up, its copy of the data included.
func TestIsolateLeader(t *testing.T) {
	c := newTestCluster(t, 3)
	cl := NewClient(c.peers, testToken)
	ctx := context.Background()
	old := c.leader()
	term := c.node(old).Status().Term
	if err := cl.Isolate(ctx, old, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if st, err := cl.StatusSince(ctx, old, 0); err != nil || st.IsolatedMs <= 0 {
		t.Fatalf("isolated node reports %+v, %v", st.Status, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var lead raft.ID
	for lead == raft.None && time.Now().Before(deadline) {
		for id := range c.peers {
			if st := c.node(id).Status(); id != old && st.State == "leader" && st.Term > term {
				lead = id
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if lead == raft.None {
		t.Fatal("no new leader while the old one is cut off")
	}
	if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: "k", Value: "v"}); err != nil {
		t.Fatal(err)
	}
	st, err := cl.StatusSince(ctx, old, 0)
	if err != nil {
		t.Fatal(err)
	}
	dropped := 0
	for _, m := range st.Messages {
		if m.Dropped {
			dropped++
		}
	}
	if dropped == 0 {
		t.Fatalf("isolated node sent %d messages, none marked dropped", len(st.Messages))
	}
	c.converged()
	if got := c.node(old).Status(); got.State != "follower" || got.Lead != c.leader() || got.Data["k"] != "v" {
		t.Fatalf("healed node: %+v", got)
	}
}

func TestTraceSince(t *testing.T) {
	var tr trace
	for i := range 600 {
		tr.add(raft.Message{Type: raft.MsgApp, To: raft.ID(i%2 + 2), Term: 1}, false)
	}
	all, next := tr.since(0)
	if next != 600 || len(all) != traceLen || all[0].Seq != 600-traceLen+1 || all[len(all)-1].Seq != 600 {
		t.Fatalf("since(0): %d messages, %d..%d, next %d", len(all), all[0].Seq, all[len(all)-1].Seq, next)
	}
	if got, _ := tr.since(590); len(got) != 10 || got[0].Seq != 591 {
		t.Fatalf("since(590): %d messages from %d", len(got), got[0].Seq)
	}
	if got, _ := tr.since(600); len(got) != 0 {
		t.Fatalf("since(600): %d messages", len(got))
	}
	// A cursor past the end belongs to an earlier run of the node.
	if got, _ := tr.since(5000); len(got) != traceLen {
		t.Fatalf("since(5000): %d messages", len(got))
	}
}
