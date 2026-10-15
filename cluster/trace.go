package cluster

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/Easlkad/quorum/raft"
)

// Sent describes a message this node sent, for watching the cluster at
// work. Dropped marks one the node discarded because it was cut off.
type Sent struct {
	Seq     uint64  `json:"seq"`
	At      int64   `json:"at"` // Unix milliseconds
	Type    string  `json:"type"`
	To      raft.ID `json:"to"`
	Term    uint64  `json:"term"`
	Entries int     `json:"entries,omitempty"`
	// OK is a granted vote or a successful append.
	OK      bool `json:"ok,omitempty"`
	Dropped bool `json:"dropped,omitempty"`
}

// traceLen is how many sent messages a node remembers.
const traceLen = 512

// trace is a ring of the latest messages sent.
type trace struct {
	mu   sync.Mutex
	ring [traceLen]Sent
	next uint64 // Seq of the next message; Seqs start at 1
}

func (t *trace) add(m raft.Message, dropped bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.next++
	t.ring[t.next%traceLen] = Sent{
		Seq: t.next, At: time.Now().UnixMilli(), Type: m.Type.String(), To: m.To, Term: m.Term,
		Entries: len(m.Entries), OK: m.Granted || m.Success, Dropped: dropped,
	}
}

// since returns the messages after seq that are still remembered, oldest
// first, and the Seq of the latest message.
func (t *trace) since(seq uint64) ([]Sent, uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	from := max(seq+1, t.next+1-min(t.next, traceLen))
	if seq > t.next {
		// The node restarted and numbers from 1 again.
		from = max(1, t.next+1-min(t.next, traceLen))
	}
	out := make([]Sent, 0, t.next+1-from)
	for s := from; s <= t.next; s++ {
		out = append(out, t.ring[s%traceLen])
	}
	return out, t.next
}

// maxIsolation bounds how long a node can be cut off with one request.
const maxIsolation = time.Minute

// isolated reports whether the node is cut off from its peers now.
func (n *Node) isolated() bool { return time.Now().UnixNano() < n.isolatedUntil.Load() }

// Isolate cuts the node off from its peers for d: every message to or from
// them is dropped, as if the network had split, while clients can still
// reach it. Zero heals at once.
func (n *Node) Isolate(d time.Duration) {
	until := int64(0)
	if d > 0 {
		until = time.Now().Add(min(d, maxIsolation)).UnixNano()
	}
	n.isolatedUntil.Store(until)
	n.log.Info("isolation", "for", d)
}

// StatusReply is the JSON body of GET /status: the node's status, the
// messages it sent after the since query parameter and the Seq to pass next
// time.
type StatusReply struct {
	Status
	Messages []Sent `json:"messages"`
	Next     uint64 `json:"next"`
}

func (n *Node) handleStatus(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
	out := StatusReply{Status: n.Status()}
	out.Messages, out.Next = n.trace.since(since)
	if left := time.Until(time.Unix(0, n.isolatedUntil.Load())); left > 0 {
		out.IsolatedMs = left.Milliseconds()
	}
	writeJSON(w, out)
}

func (n *Node) handleIsolate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Seconds float64 `json:"seconds"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&in); err != nil || in.Seconds < 0 {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	n.Isolate(time.Duration(in.Seconds * float64(time.Second)))
	w.WriteHeader(http.StatusNoContent)
}
