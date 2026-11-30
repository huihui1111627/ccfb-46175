package web

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"podsim/internal/sim"
)

//go:embed static
var staticFS embed.FS

// Server runs the virtual clock on a host-wall-clock ticker while serializing
// every clock mutation behind one mutex, so HTTP readers always see a
// consistent snapshot.
type Server struct {
	engine *sim.Engine

	mu      sync.Mutex
	running bool
	speed   float64 // virtual seconds per real second
	stopCh  chan struct{}
}

func NewServer(e *sim.Engine) *Server {
	return &Server{engine: e, speed: 120} // default: 2 virtual minutes per real second
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/snapshot", s.handleSnapshot)
	mux.HandleFunc("POST /api/control", s.handleControl)
	mux.HandleFunc("POST /api/shutdown", s.handleShutdown)
	staticSub, _ := fs.Sub(staticFS, "static")
	mux.Handle("GET /", http.FileServer(http.FS(staticSub)))
	return mux
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	snap := buildSnapshot(s.engine, s)
	s.mu.Unlock()
	writeJSON(w, snap)
}

type controlReq struct {
	Action string  `json:"action"` // pause | resume | step | setSpeed
	Speed  float64 `json:"speed"`
}

func (s *Server) handleControl(w http.ResponseWriter, r *http.Request) {
	var req controlReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch req.Action {
	case "pause":
		s.setRunningLocked(false)
	case "resume":
		s.setRunningLocked(true)
	case "step":
		// One timer firing per click; also support a batch of 50.
		n := 50
		for i := 0; i < n && s.engine.Clock.Pending() > 0; i++ {
			s.engine.Clock.Step()
		}
	case "setSpeed":
		if req.Speed > 0 {
			s.speed = req.Speed
		}
	default:
		http.Error(w, "unknown action", http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{"ok": true, "running": s.running, "speed": s.speed})
}

type shutdownReq struct {
	BudgetSeconds int `json:"budgetSeconds"`
}

func (s *Server) handleShutdown(w http.ResponseWriter, r *http.Request) {
	var req shutdownReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.BudgetSeconds <= 0 {
		req.BudgetSeconds = 120
	}
	s.mu.Lock()
	sd := s.engine.Shutdown(time.Duration(req.BudgetSeconds) * time.Second)
	s.mu.Unlock()
	writeJSON(w, map[string]any{"ok": true, "shutdownIndex": sd.Index})
}

func (s *Server) setRunningLocked(run bool) {
	if run == s.running {
		return
	}
	s.running = run
	if run {
		s.stopCh = make(chan struct{})
		go s.tickLoop(s.stopCh)
	} else if s.stopCh != nil {
		close(s.stopCh)
		s.stopCh = nil
	}
}

// tickLoop advances virtual time in fixed 100ms host ticks. The amount of
// virtual time per tick is derived from speed; all within-tick timers fire in
// the correct virtual order.
func (s *Server) tickLoop(stop chan struct{}) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			s.mu.Lock()
			if !s.running {
				s.mu.Unlock()
				return
			}
			virt := time.Duration(s.speed * 0.1 * float64(time.Second))
			deadline := s.engine.Clock.Now().Add(virt)
			s.engine.Clock.RunUntil(deadline)
			s.mu.Unlock()
		}
	}
}

// Start begins the default running loop.
func (s *Server) Start() {
	s.mu.Lock()
	s.setRunningLocked(true)
	s.mu.Unlock()
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
