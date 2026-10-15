package demo

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/raft"
)

const (
	pollEvery   = 250 * time.Millisecond
	pollTimeout = 400 * time.Millisecond
	// keepMessages is how many messages the view remembers for pages that
	// poll a little late.
	keepMessages = 600
	keepEvents   = 30
)

// Message is a message one node sent another, numbered in the order the
// view saw it.
type Message struct {
	Seq  uint64  `json:"seq"`
	From raft.ID `json:"from"`
	cluster.Sent
}

// Event is a line in the page's log.
type Event struct {
	At   int64  `json:"at"` // Unix milliseconds
	Kind string `json:"kind"`
	Text string `json:"text"`
}

// NodeView is what the page shows about one node.
type NodeView struct {
	ID raft.ID `json:"id"`
	// Up is whether the node answered the latest poll; Status is from the
	// latest answer.
	Up      bool                  `json:"up"`
	Status  cluster.Status        `json:"status"`
	Process cluster.ProcessStatus `json:"process"`
	// Behind is set while the node has not applied what the leader has
	// committed.
	Behind bool `json:"behind"`
}

// view polls the nodes and their supervisors and keeps what the page shows.
type view struct {
	nodes  map[raft.ID]string // node API base URLs
	admins map[raft.ID]string // supervisor admin base URLs
	ids    []raft.ID
	token  string
	http   *http.Client

	mu       sync.RWMutex
	state    map[raft.ID]*NodeView
	cursor   map[raft.ID]uint64 // per node: last message Seq seen
	messages []Message
	seq      uint64
	events   []Event
	leader   raft.ID
	term     uint64
	// down and cut remember nodes that were dead or isolated until they
	// have caught up again.
	down map[raft.ID]bool
	cut  map[raft.ID]bool
}

func newView(nodes, admins map[raft.ID]string, token string) *view {
	v := &view{nodes: nodes, admins: admins, token: token, http: &http.Client{Timeout: pollTimeout},
		state: map[raft.ID]*NodeView{}, cursor: map[raft.ID]uint64{},
		down: map[raft.ID]bool{}, cut: map[raft.ID]bool{}}
	for id := range nodes {
		v.ids = append(v.ids, id)
		v.state[id] = &NodeView{ID: id}
	}
	slices.Sort(v.ids)
	return v
}

func (v *view) run(ctx context.Context) {
	t := time.NewTicker(pollEvery)
	defer t.Stop()
	for {
		v.poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

type polled struct {
	id      raft.ID
	up      bool
	status  cluster.StatusReply
	process cluster.ProcessStatus
	procOK  bool
}

// poll asks every node and supervisor at once and folds the answers in.
func (v *view) poll(ctx context.Context) {
	v.mu.RLock()
	cursors := maps.Clone(v.cursor)
	v.mu.RUnlock()
	results := make([]polled, len(v.ids))
	var wg sync.WaitGroup
	for i, id := range v.ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := polled{id: id}
			p.up = v.get(ctx, v.nodes[id], fmt.Sprintf("/status?since=%d", cursors[id]), &p.status) == nil
			p.procOK = v.get(ctx, v.admins[id], "/process", &p.process) == nil
			results[i] = p
		}()
	}
	wg.Wait()
	v.fold(results, time.Now())
}

func (v *view) get(ctx context.Context, base, path string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+v.token)
	resp, err := v.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// fold merges one round of answers into the view and logs what changed.
func (v *view) fold(results []polled, now time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var fresh []Message
	for _, p := range results {
		nv := v.state[p.id]
		if p.procOK {
			nv.Process = p.process
		} else {
			nv.Process = cluster.ProcessStatus{State: "unknown"}
		}
		wasUp := nv.Up
		nv.Up = p.up
		if !p.up {
			if wasUp {
				v.log(now, "down", fmt.Sprintf("node %d stopped answering", p.id))
			}
			v.down[p.id] = true
			continue
		}
		st := p.status
		if wasUp && st.Started != nv.Status.Started || !wasUp && v.down[p.id] {
			v.log(now, "restart", fmt.Sprintf("node %d restarted from its disk: term %d, snapshot at %d, log up to %d",
				p.id, st.Term, st.Snapshot, st.LastIndex))
		}
		if st.IsolatedMs > 0 && !v.cut[p.id] {
			v.cut[p.id] = true
		} else if st.IsolatedMs == 0 && v.cut[p.id] && nv.Status.IsolatedMs > 0 {
			v.log(now, "heal", fmt.Sprintf("node %d can reach its peers again", p.id))
		}
		nv.Status = st.Status
		nv.Status.IsolatedMs = st.IsolatedMs
		for _, m := range st.Messages {
			fresh = append(fresh, Message{From: p.id, Sent: m})
		}
		v.cursor[p.id] = st.Next
	}

	// The leader is the node that leads the highest term among those up.
	var lead *NodeView
	for _, id := range v.ids {
		if nv := v.state[id]; nv.Up && nv.Status.State == "leader" && (lead == nil || nv.Status.Term > lead.Status.Term) {
			lead = nv
		}
	}
	if lead != nil && (lead.ID != v.leader || lead.Status.Term > v.term) {
		if lead.Status.Term > v.term {
			v.log(now, "leader", fmt.Sprintf("node %d won the election for term %d", lead.ID, lead.Status.Term))
		}
		v.leader, v.term = lead.ID, max(v.term, lead.Status.Term)
	}
	for _, id := range v.ids {
		nv := v.state[id]
		// Followers trail the leader by a heartbeat all the time; only a
		// node coming back from a kill or a cut is said to catch up.
		nv.Behind = (v.down[id] || v.cut[id]) && lead != nil && nv.Up && nv.Status.Applied < lead.Status.Commit
		// A node that was down or cut off has rejoined once it follows
		// the current leader and has applied everything it committed.
		if (v.down[id] || v.cut[id]) && nv.Up && nv.Status.IsolatedMs == 0 && lead != nil &&
			(id == lead.ID || nv.Status.Lead == lead.ID && !nv.Behind) {
			if id != lead.ID {
				v.log(now, "caught-up", fmt.Sprintf("node %d follows node %d again and has applied everything up to %d",
					id, lead.ID, nv.Status.Applied))
			}
			delete(v.down, id)
			delete(v.cut, id)
		}
	}

	// Messages from different nodes interleave by send time.
	slices.SortStableFunc(fresh, func(a, b Message) int { return cmp.Compare(a.At, b.At) })
	for i := range fresh {
		v.seq++
		fresh[i].Seq = v.seq
	}
	v.messages = append(v.messages, fresh...)
	if over := len(v.messages) - keepMessages; over > 0 {
		v.messages = slices.Delete(v.messages, 0, over)
	}
}

// log adds an event; the caller holds mu.
func (v *view) log(now time.Time, kind, text string) {
	v.events = append(v.events, Event{At: now.UnixMilli(), Kind: kind, Text: text})
	if over := len(v.events) - keepEvents; over > 0 {
		v.events = slices.Delete(v.events, 0, over)
	}
}

// Log adds an event from outside the poller.
func (v *view) Log(kind, text string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.log(time.Now(), kind, text)
}

// Snapshot is what GET /api/state returns.
type Snapshot struct {
	Now      int64      `json:"now"`
	Leader   raft.ID    `json:"leader"`
	Nodes    []NodeView `json:"nodes"`
	Messages []Message  `json:"messages"`
	Next     uint64     `json:"next"`
	Events   []Event    `json:"events"`
}

// snapshot returns the view, with the messages after since. A page that
// fell too far behind gets none, so it does not replay a backlog.
func (v *view) snapshot(since uint64) Snapshot {
	v.mu.RLock()
	defer v.mu.RUnlock()
	s := Snapshot{Now: time.Now().UnixMilli(), Next: v.seq, Events: slices.Clone(v.events)}
	for _, id := range v.ids {
		nv := *v.state[id]
		if id == v.leader && nv.Up && nv.Status.State == "leader" && nv.Status.Term == v.term {
			s.Leader = id
		}
		s.Nodes = append(s.Nodes, nv)
	}
	if since > 0 && since <= v.seq && v.seq-since <= 200 {
		i, _ := slices.BinarySearchFunc(v.messages, since+1, func(m Message, seq uint64) int { return cmp.Compare(m.Seq, seq) })
		s.Messages = slices.Clone(v.messages[i:])
	}
	if s.Messages == nil {
		s.Messages = []Message{}
	}
	return s
}
