package cluster

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
)

// Clients keep their connections to a node and reuse them: a pool of
// sessions calling at once opens a connection per session, not one per
// call, which would leave every closed one waiting out TIME_WAIT until the
// machine runs out of ports.
func TestClientsReuseConnections(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + l.Addr().String()
	n, err := Start(Config{ID: 1, Peers: map[raft.ID]string{1: url}, Dir: t.TempDir(),
		Tick: 10 * time.Millisecond, NoSync: true, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	var conns atomic.Int64
	srv := &http.Server{Handler: n.Handler(), ConnState: func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}}
	go srv.Serve(l)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const sessions, calls = 12, 100
	var wg sync.WaitGroup
	for s := range sessions {
		cl := NewClient(map[raft.ID]string{1: url}, "")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range calls {
				if _, err := cl.Do(ctx, kv.Op{Kind: kv.Put, Key: fmt.Sprint("k", s), Value: fmt.Sprint(i)}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if c := conns.Load(); c > 2*sessions {
		t.Fatalf("%d calls opened %d connections", sessions*calls, c)
	}
}
