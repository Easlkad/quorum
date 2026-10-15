// Package demo serves quorum's public demo: a live view of a three-node
// cluster where visitors read and write a few keys, kill a node's process or
// cut it off from the others, and watch the cluster elect a new leader and
// bring the node back.
package demo

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
)

//go:embed templates/page.html
var pageHTML string

//go:embed static
var staticFS embed.FS

// Keys are the only keys visitors can use.
var Keys = []string{"apple", "banana", "cherry", "grape", "lemon", "mango"}

// validValue is what a visitor may store: short, lower case, nothing that
// could read as a message to other visitors.
var validValue = regexp.MustCompile(`^[a-z0-9 -]{1,24}$`)

// Options configure the demo.
type Options struct {
	// Nodes and Admins map each node to its API and its supervisor's admin
	// API base URLs; Token authenticates to both.
	Nodes  map[raft.ID]string
	Admins map[raft.ID]string
	Token  string
	// ClientIPHeader is the header in which the edge proxy passes the
	// client's IP (CF-Connecting-IP). It is read only from requests whose
	// peer is in TrustedProxies.
	ClientIPHeader string
	TrustedProxies []netip.Prefix
	// SiteURL, when set, is linked from the page (the showcase site).
	SiteURL string
	// Cooldown is the pause, shared by every visitor, after a node is
	// killed or cut off: 30s. IsolateFor is how long a cut lasts: 15s.
	Cooldown   time.Duration
	IsolateFor time.Duration
	// Logger reports failures; nil is slog.Default(). Client IPs are never
	// logged.
	Logger *slog.Logger
}

// Server is the demo. Run polls the cluster; Handler serves the page.
type Server struct {
	opts Options
	log  *slog.Logger
	view *view
	page *template.Template
	http *http.Client

	clients chan *cluster.Client // operations in flight at most len

	mu            sync.Mutex
	cooldownUntil time.Time

	pollLimit   *limiter // per client IP
	opLimit     *limiter // per client IP
	chaosLimit  *limiter // per client IP
	globalLimit *limiter // all visitors' operations together
}

// New returns the demo server.
func New(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Cooldown == 0 {
		opts.Cooldown = 30 * time.Second
	}
	if opts.IsolateFor == 0 {
		opts.IsolateFor = 15 * time.Second
	}
	s := &Server{
		opts: opts, log: opts.Logger, view: newView(opts.Nodes, opts.Admins, opts.Token),
		http:        &http.Client{Timeout: 3 * time.Second},
		clients:     make(chan *cluster.Client, 4),
		pollLimit:   newLimiter(40, 8),       // about four polls a second per page
		opLimit:     newLimiter(10, 30.0/60), // reads and writes
		chaosLimit:  newLimiter(3, 3.0/60),   // kills and cuts
		globalLimit: newLimiter(20, 10),      // everyone's reads and writes
	}
	for range cap(s.clients) {
		s.clients <- cluster.NewClient(opts.Nodes, opts.Token)
	}
	static, _ := fs.Sub(staticFS, "static")
	versions := map[string]string{}
	_ = fs.WalkDir(static, ".", func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			b, _ := fs.ReadFile(static, p)
			sum := sha256.Sum256(b)
			versions[p] = hex.EncodeToString(sum[:4])
		}
		return nil
	})
	s.page = template.Must(template.New("page").Funcs(template.FuncMap{
		"asset": func(name string) string { return "/static/" + name + "?v=" + versions[name] },
		"role":  roleOf,
		"get":   func(m map[string]string, k string) string { return m[k] },
		// Nodes sit on a circle, the first at the top.
		"px": func(i, n int) string { return fmt.Sprintf("%.0f", 300+190*math.Sin(2*math.Pi*float64(i)/float64(n))) },
		"py": func(i, n int) string { return fmt.Sprintf("%.0f", 200-150*math.Cos(2*math.Pi*float64(i)/float64(n))) },
	}).Parse(pageHTML))
	return s
}

// Run polls the cluster until ctx ends.
func (s *Server) Run(ctx context.Context) { s.view.run(ctx) }

// Handler serves the demo.
func (s *Server) Handler() http.Handler {
	static, _ := fs.Sub(staticFS, "static")
	files := http.StripPrefix("/static/", http.FileServerFS(static))
	limit := func(l *limiter, h http.HandlerFunc) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !l.allow(s.clientIP(r)) {
				s.fail(w, r, http.StatusTooManyRequests, "busy", "Too many requests from your address; try again in a few seconds.")
				return
			}
			h(w, r)
		})
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.Handle("GET /static/", limit(s.pollLimit, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=86400")
		files.ServeHTTP(w, r)
	}))
	mux.Handle("GET /{$}", limit(s.pollLimit, s.index))
	mux.Handle("GET /api/state", limit(s.pollLimit, s.state))
	mux.Handle("POST /write", limit(s.opLimit, s.write))
	mux.Handle("POST /read", limit(s.opLimit, s.read))
	mux.Handle("POST /kill", limit(s.chaosLimit, s.kill))
	mux.Handle("POST /isolate", limit(s.chaosLimit, s.isolate))
	return secure(mux)
}

// secure sets a strict Content-Security-Policy and refuses cross-origin
// posts: browsers send Sec-Fetch-Site, and Origin on every POST.
func secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; "+
			"connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		if r.Method == http.MethodPost && !sameOrigin(r) {
			http.Error(w, "cross-origin request refused", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func sameOrigin(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "", "same-origin", "none":
	default:
		return false
	}
	o := r.Header.Get("Origin")
	if o == "" {
		return true // not a browser: nothing here acts on a visitor's behalf
	}
	u, err := url.Parse(o)
	return err == nil && u.Host == r.Host
}

func (s *Server) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if s.opts.ClientIPHeader == "" {
		return host
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	for _, p := range s.opts.TrustedProxies {
		if p.Contains(peer.Unmap()) {
			if v := strings.TrimSpace(r.Header.Get(s.opts.ClientIPHeader)); v != "" {
				return v
			}
			break
		}
	}
	return host
}

// roleOf names what a node is doing, as the page shows it.
func roleOf(nv NodeView) string {
	switch {
	case !nv.Up:
		return "down"
	case nv.Status.IsolatedMs > 0:
		return "cut off"
	}
	return nv.Status.State
}

type pageData struct {
	Snapshot
	Keys    []string
	SiteURL string
	Error   string
}

// errorText are the messages a redirect without JavaScript can show.
var errorText = map[string]string{
	"busy":     "The demo is busy or you sent many requests; try again in a few seconds.",
	"cooldown": "Someone just broke the cluster; the buttons rest for a few seconds so everyone can watch it recover.",
	"invalid":  "Pick one of the keys and a value of 1 to 24 characters: a–z, 0–9, space or dash.",
	"down":     "That node is not running right now.",
	"failed":   "The cluster did not answer in time; try again.",
}

func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	data := pageData{Snapshot: s.view.snapshot(0), Keys: Keys, SiteURL: s.opts.SiteURL,
		Error: errorText[r.URL.Query().Get("e")]}
	var buf bytes.Buffer
	if err := s.page.Execute(&buf, data); err != nil {
		s.log.Error("render page", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Write(buf.Bytes())
}

// State is the JSON body of GET /api/state.
type State struct {
	Snapshot
	// CooldownUntil is when the kill and cut buttons work again, Unix
	// milliseconds; zero if they work now.
	CooldownUntil int64 `json:"cooldownUntil"`
}

func (s *Server) state(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
	writeJSON(w, http.StatusOK, State{Snapshot: s.view.snapshot(since), CooldownUntil: s.cooldown()})
}

func (s *Server) cooldown() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Now().Before(s.cooldownUntil) {
		return s.cooldownUntil.UnixMilli()
	}
	return 0
}

// Result answers a POST from the page's script.
type Result struct {
	OK      bool    `json:"ok"`
	Message string  `json:"message"`
	Node    raft.ID `json:"node,omitempty"`
	Value   string  `json:"value,omitempty"`
	Found   bool    `json:"found,omitempty"`
	Ms      int64   `json:"ms,omitempty"`
}

func wantsJSON(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Accept"), "application/json")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// fail answers a POST that did nothing: JSON for the script, a redirect
// back to the page otherwise.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, code int, kind, msg string) {
	if r.Method != http.MethodPost || wantsJSON(r) {
		writeJSON(w, code, Result{Message: msg})
		return
	}
	http.Redirect(w, r, "/?e="+kind, http.StatusSeeOther)
}

func (s *Server) done(w http.ResponseWriter, r *http.Request, res Result) {
	res.OK = true
	if wantsJSON(r) {
		writeJSON(w, http.StatusOK, res)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *Server) node(r *http.Request) (raft.ID, bool) {
	id, err := strconv.ParseUint(r.FormValue("node"), 10, 64)
	_, ok := s.opts.Admins[raft.ID(id)]
	return raft.ID(id), err == nil && ok
}

// operate runs op on the cluster with one of the pooled clients.
func (s *Server) operate(w http.ResponseWriter, r *http.Request, op kv.Op) (kv.Result, raft.ID, time.Duration, bool) {
	if !s.globalLimit.allow("") {
		s.fail(w, r, http.StatusTooManyRequests, "busy", errorText["busy"])
		return kv.Result{}, 0, 0, false
	}
	var c *cluster.Client
	select {
	case c = <-s.clients:
		defer func() { s.clients <- c }()
	case <-time.After(3 * time.Second):
		s.fail(w, r, http.StatusServiceUnavailable, "busy", errorText["busy"])
		return kv.Result{}, 0, 0, false
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	start := time.Now()
	res, err := c.Do(ctx, op)
	took := time.Since(start)
	if err != nil {
		s.fail(w, r, http.StatusGatewayTimeout, "failed", errorText["failed"])
		return kv.Result{}, 0, 0, false
	}
	return res, c.Leader(), took, true
}

func validKey(k string) bool {
	for _, key := range Keys {
		if k == key {
			return true
		}
	}
	return false
}

func (s *Server) write(w http.ResponseWriter, r *http.Request) {
	key, value := r.FormValue("key"), strings.TrimSpace(r.FormValue("value"))
	if !validKey(key) || !validValue.MatchString(value) {
		s.fail(w, r, http.StatusBadRequest, "invalid", errorText["invalid"])
		return
	}
	_, node, took, ok := s.operate(w, r, kv.Op{Kind: kv.Put, Key: key, Value: value})
	if !ok {
		return
	}
	s.view.Log("write", fmt.Sprintf("a visitor wrote %s = %q; leader node %d answered once a majority had it on disk (%d ms)",
		key, value, node, took.Milliseconds()))
	s.done(w, r, Result{Message: fmt.Sprintf("%s = %q committed", key, value), Node: node, Ms: took.Milliseconds()})
}

func (s *Server) read(w http.ResponseWriter, r *http.Request) {
	key := r.FormValue("key")
	if !validKey(key) {
		s.fail(w, r, http.StatusBadRequest, "invalid", errorText["invalid"])
		return
	}
	res, node, took, ok := s.operate(w, r, kv.Op{Kind: kv.Get, Key: key})
	if !ok {
		return
	}
	got := "is not set"
	if res.Found {
		got = fmt.Sprintf("= %q", res.Value)
	}
	s.view.Log("read", fmt.Sprintf("a visitor read %s %s; leader node %d confirmed with a majority that it still leads (%d ms)",
		key, got, node, took.Milliseconds()))
	s.done(w, r, Result{Message: fmt.Sprintf("%s %s", key, got), Node: node, Value: res.Value, Found: res.Found, Ms: took.Milliseconds()})
}

var errCooldown = errors.New("cooldown")

// chaos runs a kill or a cut under the shared cooldown. The cooldown is
// claimed before act runs, so two visitors cannot both get through, and
// given back if act fails.
func (s *Server) chaos(act func() error) error {
	s.mu.Lock()
	if time.Now().Before(s.cooldownUntil) {
		s.mu.Unlock()
		return errCooldown
	}
	claimed := time.Now().Add(s.opts.Cooldown)
	s.cooldownUntil = claimed
	s.mu.Unlock()
	err := act()
	if err != nil {
		s.mu.Lock()
		if s.cooldownUntil.Equal(claimed) {
			s.cooldownUntil = time.Time{}
		}
		s.mu.Unlock()
	}
	return err
}

func (s *Server) kill(w http.ResponseWriter, r *http.Request) {
	id, ok := s.node(r)
	if !ok {
		s.fail(w, r, http.StatusBadRequest, "invalid", "Unknown node.")
		return
	}
	role := s.role(id)
	err := s.chaos(func() error { return s.post(r.Context(), s.opts.Admins[id], "/kill", nil) })
	if s.chaosFailed(w, r, err) {
		return
	}
	s.view.Log("kill", fmt.Sprintf("a visitor killed node %d%s with SIGKILL; it stays down for a few seconds", id, role))
	s.done(w, r, Result{Message: fmt.Sprintf("node %d killed", id), Node: id})
}

func (s *Server) isolate(w http.ResponseWriter, r *http.Request) {
	id, ok := s.node(r)
	if !ok {
		s.fail(w, r, http.StatusBadRequest, "invalid", "Unknown node.")
		return
	}
	role := s.role(id)
	secs := s.opts.IsolateFor.Seconds()
	err := s.chaos(func() error {
		return s.post(r.Context(), s.opts.Nodes[id], "/admin/isolate", map[string]float64{"seconds": secs})
	})
	if s.chaosFailed(w, r, err) {
		return
	}
	s.view.Log("cut", fmt.Sprintf("a visitor cut node %d%s off from the others for %.0f s; clients can still reach it", id, role, secs))
	s.done(w, r, Result{Message: fmt.Sprintf("node %d cut off", id), Node: id})
}

func (s *Server) chaosFailed(w http.ResponseWriter, r *http.Request, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, errCooldown):
		s.fail(w, r, http.StatusTooManyRequests, "cooldown", errorText["cooldown"])
	default:
		s.fail(w, r, http.StatusConflict, "down", errorText["down"])
	}
	return true
}

// role describes a node for the log: " (the leader)" or nothing.
func (s *Server) role(id raft.ID) string {
	if s.view.snapshot(0).Leader == id {
		return " (the leader)"
	}
	return ""
}

func (s *Server) post(ctx context.Context, base, path string, body any) error {
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.opts.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("%s: %s", path, resp.Status)
	}
	return nil
}

// limiter is a token bucket per key.
type limiter struct {
	burst, rate float64 // tokens, tokens per second
	mu          sync.Mutex
	buckets     map[string]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newLimiter(burst, perSecond float64) *limiter {
	return &limiter{burst: burst, rate: perSecond, buckets: map[string]*bucket{}}
}

func (l *limiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if len(l.buckets) > 10000 {
		for k, b := range l.buckets {
			if now.Sub(b.last) > 10*time.Minute {
				delete(l.buckets, k)
			}
		}
	}
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	b.tokens = min(l.burst, b.tokens+now.Sub(b.last).Seconds()*l.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
