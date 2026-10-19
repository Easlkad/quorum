package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

// Client talks to a cluster over HTTP. It keeps one session: operations are
// numbered and a timed-out operation is resent under the same number until
// some node answers, so each write takes effect once. Operations run one at
// a time; a Client is safe for concurrent use but serializes them.
type Client struct {
	nodes map[raft.ID]string
	ids   []raft.ID
	token string
	http  *http.Client

	mu     sync.Mutex
	id     uint64
	seq    uint64
	leader raft.ID
}

// transport is what every Client sends with. It keeps as many idle
// connections to a node as sessions are likely to call it at once; the
// default keeps two, so a pool of sessions under load would open a
// connection per call and leave the closed ones in TIME_WAIT until the
// machine runs out of ports.
var transport = func() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 64
	return t
}()

// NewClient returns a client with a random session ID.
func NewClient(nodes map[raft.ID]string, token string) *Client {
	c := &Client{nodes: nodes, token: token, id: rand.Uint64()>>1 + 1,
		http: &http.Client{Transport: transport, Timeout: requestTimeout + time.Second}}
	for id := range nodes {
		c.ids = append(c.ids, id)
	}
	slices.Sort(c.ids)
	c.leader = c.ids[rand.IntN(len(c.ids))]
	return c
}

// Leader returns the node that answered last, the client's guess at the
// leader.
func (c *Client) Leader() raft.ID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader
}

// Do runs a key-value operation, as Call does.
func (c *Client) Do(ctx context.Context, op kv.Op) (kv.Result, error) {
	res, err := c.Call(ctx, op.Kind == kv.Get, kv.EncodeOp(op))
	return kv.DecodeResult(res), err
}

// ErrRejected is returned for a command the cluster's service refuses.
var ErrRejected = errors.New("cluster: command rejected")

// Call runs a command of the cluster's service, trying nodes until one
// serves it or ctx ends, and returns its result. If ctx ends, a write may or
// may not have taken effect.
func (c *Client) Call(ctx context.Context, read bool, cmd []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	req := RSMRequest{Client: c.id, Seq: c.seq, Read: read, Cmd: cmd}
	target := c.leader
	for {
		rep, err := c.call(ctx, target, req)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var pause time.Duration
		switch {
		case errors.Is(err, ErrRejected):
			return nil, err
		case err != nil:
			// Down, unreachable or refusing: try the next node.
			target, pause = c.next(target), 50*time.Millisecond
		case rep.Status == rsm.OK.String():
			c.leader = target
			return rep.Result, nil
		case rep.Status == rsm.NotLeader.String() && rep.Leader != raft.None && rep.Leader != target:
			target = rep.Leader
		case rep.Status == rsm.Retry.String():
		default:
			// No leader known, or the request did not settle: an election
			// may be under way.
			target, pause = c.next(target), 100*time.Millisecond
		}
		if pause > 0 {
			select {
			case <-time.After(pause):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
}

func (c *Client) next(id raft.ID) raft.ID {
	i := slices.Index(c.ids, id)
	return c.ids[(i+1)%len(c.ids)]
}

func (c *Client) call(ctx context.Context, id raft.ID, in RSMRequest) (RSMReply, error) {
	body, _ := json.Marshal(in)
	var out RSMReply
	err := c.request(ctx, id, http.MethodPost, "/rsm", bytes.NewReader(body), &out)
	return out, err
}

// Status fetches a node's status.
func (c *Client) Status(ctx context.Context, id raft.ID) (Status, error) {
	var st Status
	err := c.request(ctx, id, http.MethodGet, "/status", nil, &st)
	return st, err
}

// StatusSince fetches a node's status with the messages it sent after
// message seq.
func (c *Client) StatusSince(ctx context.Context, id raft.ID, seq uint64) (StatusReply, error) {
	var st StatusReply
	err := c.request(ctx, id, http.MethodGet, fmt.Sprintf("/status?since=%d", seq), nil, &st)
	return st, err
}

// Isolate cuts a node off from its peers for d; zero heals it.
func (c *Client) Isolate(ctx context.Context, id raft.ID, d time.Duration) error {
	body, _ := json.Marshal(map[string]float64{"seconds": d.Seconds()})
	return c.request(ctx, id, http.MethodPost, "/admin/isolate", bytes.NewReader(body), nil)
}

func (c *Client) request(ctx context.Context, id raft.ID, method, path string, body *bytes.Reader, out any) error {
	url, ok := c.nodes[id]
	if !ok {
		return fmt.Errorf("cluster: no node %d", id)
	}
	var req *http.Request
	var err error
	if body != nil {
		req, err = http.NewRequestWithContext(ctx, method, url+path, body)
	} else {
		req, err = http.NewRequestWithContext(ctx, method, url+path, nil)
	}
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	setToken(req, c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// Read to the end, so the connection is reused.
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
	}()
	switch {
	case out == nil && resp.StatusCode == http.StatusNoContent:
		return nil
	case resp.StatusCode == http.StatusBadRequest:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%w: %s", ErrRejected, bytes.TrimSpace(msg))
	case out == nil || resp.StatusCode != http.StatusOK:
		return fmt.Errorf("cluster: node %d: %s", id, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
