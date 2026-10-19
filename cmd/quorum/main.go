// Command quorum runs one member of a quorum cluster: a key-value store, or
// with -service ledger a double-entry ledger.
//
//	quorum -id 1 -peers 1=http://node1:8080,2=http://node2:8080,3=http://node3:8080 -data /data
//
// Peers authenticate with the shared token in QUORUM_TOKEN. Under
//
//	quorum supervise -admin :8081 -- -id 1 ...
//
// it runs the node as a child process, restarts it whenever it exits and
// serves an admin API, behind the same token, that kills it.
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
	run := run
	if len(os.Args) > 1 && os.Args[1] == "supervise" {
		run = func() error { return supervise(os.Args[2:]) }
	}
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
		service   = flag.String("service", "kv", "state machine to replicate: kv or ledger")
	)
	flag.Parse()
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		return err
	}
	svc, ok := cluster.Services[*service]
	if !ok {
		return fmt.Errorf("unknown service %q", *service)
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	n, err := cluster.Start(cluster.Config{
		ID: raft.ID(*id), Peers: peers, Dir: *dir, Service: svc, Token: os.Getenv("QUORUM_TOKEN"),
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

// supervise runs a node as a child process and serves the admin API that
// kills it: quorum supervise [-admin addr] [-kill-delay d] -- node flags...
func supervise(args []string) error {
	fs := flag.NewFlagSet("quorum supervise", flag.ContinueOnError)
	admin := fs.String("admin", ":8081", "address to serve the admin API on")
	delay := fs.Duration("kill-delay", 8*time.Second, "how long a killed node stays down")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() == 0 {
		return errors.New("supervise: node flags expected after --")
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("supervisor", true)
	sup := &cluster.Supervisor{Command: exe, Args: fs.Args(), KillDelay: *delay, Logger: logger}
	srv := &http.Server{
		Addr:              *admin,
		Handler:           sup.Handler(os.Getenv("QUORUM_TOKEN")),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()
	done := make(chan struct{})
	go func() { sup.Run(ctx); close(done) }()
	select {
	case err = <-served:
		stop()
	case <-done:
		err = nil
	}
	<-done
	shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shut)
	return err
}
