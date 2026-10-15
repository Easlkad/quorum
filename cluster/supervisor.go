package cluster

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Supervisor runs a node as a child process and starts it again whenever it
// exits: after KillDelay when it was killed through Kill, after a short,
// growing pause when it failed on its own. Killing is SIGKILL, a crash
// without any shutdown, so the node comes back from whatever its storage
// holds.
type Supervisor struct {
	// Command and Args start the node.
	Command string
	Args    []string
	// KillDelay is how long a killed node stays down: 8s.
	KillDelay time.Duration
	Logger    *slog.Logger

	mu       sync.Mutex
	proc     *os.Process
	killing  bool
	status   ProcessStatus
	backoff  time.Duration
	runStart time.Time
}

// ProcessStatus is the supervisor's view of its node.
type ProcessStatus struct {
	// State is "running", "killed" (by Kill, waiting to restart),
	// "crashed" (exited on its own, waiting to restart) or "stopped".
	State    string `json:"state"`
	PID      int    `json:"pid,omitempty"`
	Restarts int    `json:"restarts"`
	// Since is when State began, RestartAt when a stopped node starts
	// again; Unix milliseconds.
	Since     int64 `json:"since"`
	RestartAt int64 `json:"restartAt,omitempty"`
}

const (
	minBackoff = time.Second
	maxBackoff = 10 * time.Second
)

// Status returns the node's process state.
func (s *Supervisor) Status() ProcessStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Kill kills the running node. It reports false if the node is not running.
func (s *Supervisor) Kill() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status.State != "running" || s.proc == nil || s.killing {
		return false
	}
	s.killing = true
	if err := s.proc.Kill(); err != nil {
		s.killing = false
		return false
	}
	return true
}

// Run keeps the node running until ctx ends, then stops it gracefully,
// killing it if it takes longer than ten seconds.
func (s *Supervisor) Run(ctx context.Context) {
	if s.KillDelay == 0 {
		s.KillDelay = 8 * time.Second
	}
	if s.Logger == nil {
		s.Logger = slog.Default()
	}
	for first := true; ; first = false {
		if !first {
			s.mu.Lock()
			s.status.Restarts++
			s.mu.Unlock()
		}
		exited, ok := s.start()
		if ok {
			select {
			case <-exited:
			case <-ctx.Done():
				s.terminate(exited)
				s.set("stopped", 0, 0)
				return
			}
		}
		pause := s.exited(ok)
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			s.set("stopped", 0, 0)
			return
		}
	}
}

// start starts the node and returns a channel closed when it exits.
func (s *Supervisor) start() (<-chan struct{}, bool) {
	cmd := exec.Command(s.Command, s.Args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		s.Logger.Error("start node", "err", err)
		return nil, false
	}
	s.mu.Lock()
	s.proc = cmd.Process
	s.runStart = time.Now()
	s.mu.Unlock()
	s.set("running", cmd.Process.Pid, 0)
	exited := make(chan struct{})
	go func() {
		err := cmd.Wait()
		s.Logger.Info("node exited", "err", err)
		close(exited)
	}()
	return exited, true
}

// exited records why the node stopped and returns how long to wait before
// starting it again.
func (s *Supervisor) exited(started bool) time.Duration {
	s.mu.Lock()
	killed := s.killing
	s.killing = false
	s.proc = nil
	ranFor := time.Since(s.runStart)
	s.mu.Unlock()
	if killed {
		s.set("killed", 0, s.KillDelay)
		return s.KillDelay
	}
	// A node that keeps failing right away is restarted ever more slowly.
	if !started || ranFor < time.Minute {
		s.backoff = min(max(2*s.backoff, minBackoff), maxBackoff)
	} else {
		s.backoff = minBackoff
	}
	s.set("crashed", 0, s.backoff)
	return s.backoff
}

func (s *Supervisor) terminate(exited <-chan struct{}) {
	s.mu.Lock()
	p := s.proc
	s.mu.Unlock()
	if p == nil {
		return
	}
	// Windows cannot deliver SIGTERM; kill there.
	if err := p.Signal(syscall.SIGTERM); err != nil {
		p.Kill()
	}
	select {
	case <-exited:
	case <-time.After(10 * time.Second):
		p.Kill()
		<-exited
	}
}

func (s *Supervisor) set(state string, pid int, restartIn time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.status.State, s.status.PID, s.status.Since = state, pid, now.UnixMilli()
	s.status.RestartAt = 0
	if restartIn > 0 {
		s.status.RestartAt = now.Add(restartIn).UnixMilli()
	}
}

// Handler serves the supervisor's admin API, all but /healthz behind token:
// POST /kill kills the node (409 if it is not running), GET /process
// returns its ProcessStatus, GET /healthz reports that the supervisor runs.
func (s *Supervisor) Handler(token string) http.Handler {
	admin := http.NewServeMux()
	admin.HandleFunc("POST /kill", func(w http.ResponseWriter, r *http.Request) {
		if !s.Kill() {
			http.Error(w, "node is not running", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	admin.HandleFunc("GET /process", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, s.Status())
	})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	mux.Handle("/", requireToken(token, admin))
	return mux
}
