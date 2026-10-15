// Command quorumdemo serves quorum's public demo page in front of a running
// cluster whose nodes are each run by quorum supervise.
//
// Environment:
//
//	QUORUM_NODES      node API URLs as id=url, comma separated
//	QUORUM_ADMINS     supervisor admin URLs as id=url, comma separated
//	QUORUM_TOKEN      token for both
//	CLIENT_IP_HEADER  header with the client IP set by the edge proxy (CF-Connecting-IP)
//	TRUSTED_PROXIES   comma-separated networks allowed to set that header
//	SITE_URL          showcase site linked from the page
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Easlkad/quorum/internal/demo"
	"github.com/Easlkad/quorum/raft"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	flag.Parse()
	if err := run(*addr); err != nil {
		slog.Error("quorumdemo", "err", err)
		os.Exit(1)
	}
}

func run(addr string) error {
	nodes, err := parseURLs("QUORUM_NODES")
	if err != nil {
		return err
	}
	admins, err := parseURLs("QUORUM_ADMINS")
	if err != nil {
		return err
	}
	for id := range nodes {
		if _, ok := admins[id]; !ok {
			return fmt.Errorf("QUORUM_ADMINS has no URL for node %d", id)
		}
	}
	token := os.Getenv("QUORUM_TOKEN")
	if token == "" {
		return errors.New("QUORUM_TOKEN is required")
	}
	var trusted []netip.Prefix
	for s := range strings.SplitSeq(os.Getenv("TRUSTED_PROXIES"), ",") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return fmt.Errorf("TRUSTED_PROXIES: %w", err)
		}
		trusted = append(trusted, p)
	}
	header := os.Getenv("CLIENT_IP_HEADER")
	if header != "" && len(trusted) == 0 {
		slog.Warn("CLIENT_IP_HEADER is ignored without TRUSTED_PROXIES")
		header = ""
	}
	d := demo.New(demo.Options{Nodes: nodes, Admins: admins, Token: token,
		ClientIPHeader: header, TrustedProxies: trusted, SiteURL: strings.TrimSuffix(os.Getenv("SITE_URL"), "/")})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go d.Run(ctx)
	srv := &http.Server{
		Addr: addr, Handler: d.Handler(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 20 * time.Second, IdleTimeout: time.Minute,
	}
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()
	slog.Info("quorum demo listening", "addr", addr, "nodes", slices.Sorted(maps.Keys(nodes)))
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shut)
}

func parseURLs(env string) (map[raft.ID]string, error) {
	out := map[raft.ID]string{}
	for p := range strings.SplitSeq(os.Getenv(env), ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		k, v, ok := strings.Cut(p, "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || !strings.HasPrefix(v, "http") {
			return nil, fmt.Errorf("%s: bad entry %q, want id=http://host:port", env, p)
		}
		out[raft.ID(id)] = strings.TrimSuffix(v, "/")
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s is required", env)
	}
	return out, nil
}
