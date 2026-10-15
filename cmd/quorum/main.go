// Command quorum runs one member of a quorum key-value cluster.
//
//	quorum -id 1 -peers 1=http://node1:8080,2=http://node2:8080,3=http://node3:8080 -data /data
//
// Peers authenticate with the shared token in QUORUM_TOKEN.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/raft"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id        = flag.Uint64("id", 0, "this node's ID")
		peersFlag = flag.String("peers", "", "every member as id=url, comma separated")
		listen    = flag.String("listen", ":8080", "address to serve the node's API on")
		dir       = flag.String("data", "data", "directory for the node's storage")
		tick      = flag.Duration("tick", 100*time.Millisecond, "length of a raft tick")
		election  = flag.Int("election-tick", 10, "minimum election timeout, in ticks")
		heartbeat = flag.Int("heartbeat-tick", 2, "heartbeat interval, in ticks")
		every     = flag.Uint64("snapshot-every", 64, "applied entries between snapshots")
		debug     = flag.Bool("debug", false, "log every failed send")
	)
	flag.Parse()
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		return err
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	n, err := cluster.Start(cluster.Config{
		ID: raft.ID(*id), Peers: peers, Dir: *dir, Token: os.Getenv("QUORUM_TOKEN"),
		Tick: *tick, ElectionTick: *election, HeartbeatTick: *heartbeat, SnapshotEvery: *every,
		Logger: logger,
	})
	if err != nil {
		return err
	}
	srv := &http.Server{
		Addr:              *listen,
		Handler:           n.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
	}
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sig:
		logger.Info("shutting down")
	case err := <-served:
		n.Stop()
		return err
	case <-n.Done():
		srv.Close()
		return n.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	n.Stop()
	return nil
}

func parsePeers(s string) (map[raft.ID]string, error) {
	peers := map[raft.ID]string{}
	for p := range strings.SplitSeq(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || !strings.HasPrefix(v, "http") {
			return nil, fmt.Errorf("bad peer %q, want id=http://host:port", p)
		}
		if _, dup := peers[raft.ID(id)]; dup {
			return nil, fmt.Errorf("peer %d listed twice", id)
		}
		peers[raft.ID(id)] = strings.TrimSuffix(v, "/")
	}
	if len(peers) == 0 {
		return nil, errors.New("-peers is required")
	}
	return peers, nil
}
