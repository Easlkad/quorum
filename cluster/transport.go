package cluster

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/gob"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

const (
	// maxBatch caps the messages sent to a peer in one request.
	maxBatch = 64
	// maxRaftBody bounds a request from a peer; a snapshot is the largest
	// message.
	maxRaftBody = 32 << 20
	// requestTimeout is how long the node waits for a client request to
	// settle before telling the client to try elsewhere.
	requestTimeout = 2 * time.Second
)

// peer sends messages to one other member. Messages travel one way: the
// answer to a request is a message of its own. Sending never blocks the
// node's loop; when the peer cannot keep up messages are dropped, which Raft
// recovers from like any loss.
type peer struct {
	n      *Node
	id     raft.ID
	url    string
	queue  chan raft.Message
	quit   chan struct{}
	client *http.Client
}

func newPeer(n *Node, id raft.ID, url string) *peer {
	p := &peer{
		n: n, id: id, url: url + "/raft",
		queue:  make(chan raft.Message, 256),
		quit:   make(chan struct{}),
		client: &http.Client{Timeout: 2 * time.Second},
	}
	go p.run()
	return p
}

func (p *peer) send(m raft.Message) {
	select {
	case p.queue <- m:
	default:
	}
}

func (p *peer) close() { close(p.quit) }

func (p *peer) run() {
	for {
		select {
		case <-p.quit:
			return
		case m := <-p.queue:
			batch := []raft.Message{m}
		more:
			for len(batch) < maxBatch {
				select {
				case m := <-p.queue:
					batch = append(batch, m)
				default:
					break more
				}
			}
			p.post(batch)
		}
	}
}

func (p *peer) post(batch []raft.Message) {
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(batch); err != nil {
		p.n.log.Error("encode messages", "to", p.id, "err", err)
		return
	}
	req, err := http.NewRequest(http.MethodPost, p.url, &body)
	if err != nil {
		p.n.log.Error("message request", "to", p.id, "err", err)
		return
	}
	req.Header.Set("Content-Type", "application/x-gob")
	setToken(req, p.n.cfg.Token)
	resp, err := p.client.Do(req)
	if err != nil {
		p.n.log.Debug("send failed", "to", p.id, "err", err)
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		p.n.log.Debug("peer refused messages", "to", p.id, "status", resp.StatusCode)
	}
}

func setToken(req *http.Request, token string) {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

// requireToken refuses requests that do not carry token, unless it is empty.
func requireToken(token string, h http.Handler) http.Handler {
	if token == "" {
		return h
	}
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func (n *Node) handleRaft(w http.ResponseWriter, r *http.Request) {
	var ms []raft.Message
	if err := gob.NewDecoder(http.MaxBytesReader(w, r.Body, maxRaftBody)).Decode(&ms); err != nil {
		http.Error(w, "bad messages", http.StatusBadRequest)
		return
	}
	if !n.isolated() {
		n.receive(ms)
	}
	w.WriteHeader(http.StatusNoContent)
}

// KVRequest is the JSON body of POST /kv. Op is "get", "put" or "delete".
type KVRequest struct {
	Client uint64 `json:"client"`
	Seq    uint64 `json:"seq"`
	Op     string `json:"op"`
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
}

// KVReply answers a KVRequest. Status is "ok", "not-leader" (Leader, if not
// zero, is a hint), "retry" (resend to the same node) or "timeout" (the
// request did not settle in time; it may still take effect, so resend it
// under the same Seq, preferably to another node).
type KVReply struct {
	Status string  `json:"status"`
	Leader raft.ID `json:"leader,omitempty"`
	Value  string  `json:"value,omitempty"`
	Found  bool    `json:"found"`
}

const statusTimeout = "timeout"

func parseOp(s string) (kv.OpKind, bool) {
	for _, k := range []kv.OpKind{kv.Get, kv.Put, kv.Delete} {
		if k.String() == s {
			return k, true
		}
	}
	return 0, false
}

func (n *Node) handleKV(w http.ResponseWriter, r *http.Request) {
	var in KVRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&in); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	kind, ok := parseOp(in.Op)
	if !ok {
		http.Error(w, "unknown op", http.StatusBadRequest)
		return
	}
	req := kv.Request{Client: in.Client, Seq: in.Seq, Op: kv.Op{Kind: kind, Key: in.Key, Value: in.Value}}
	rep, ok := n.serve(w, r, req.Command())
	if !ok {
		return
	}
	res := kv.DecodeResult(rep.Result)
	writeJSON(w, KVReply{Status: rep.Status, Leader: rep.Leader, Value: res.Value, Found: res.Found})
}

// RSMRequest is the JSON body of POST /rsm: a command of the node's service,
// base64 in JSON, numbered as rsm.Request describes.
type RSMRequest struct {
	Client uint64 `json:"client"`
	Seq    uint64 `json:"seq"`
	Read   bool   `json:"read,omitempty"`
	Cmd    []byte `json:"cmd"`
}

// RSMReply answers an RSMRequest. Status is as in KVReply; with "ok",
// Result is the command's result.
type RSMReply struct {
	Status string  `json:"status"`
	Leader raft.ID `json:"leader,omitempty"`
	Result []byte  `json:"result,omitempty"`
}

func (n *Node) handleRSM(w http.ResponseWriter, r *http.Request) {
	var in RSMRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2*MaxCommand)).Decode(&in); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	rep, ok := n.serve(w, r, rsm.Request{Client: in.Client, Seq: in.Seq, Read: in.Read, Cmd: in.Cmd})
	if ok {
		writeJSON(w, RSMReply(rep))
	}
}

// served is a reply as the HTTP API reports it.
type served struct {
	Status string
	Leader raft.ID
	Result []byte
}

// serve runs a client request, answering the errors it ends in itself; ok
// means the caller is to write the reply.
func (n *Node) serve(w http.ResponseWriter, r *http.Request, req rsm.Request) (rep served, ok bool) {
	if err := n.validate(req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return served{}, false
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	out, err := n.Do(ctx, req)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return served{Status: statusTimeout}, true
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return served{}, false
	}
	return served{Status: out.Status.String(), Leader: out.Leader, Result: out.Result}, true
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(v)
}
