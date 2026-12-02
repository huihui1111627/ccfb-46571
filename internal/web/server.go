// Package web serves the lock-manager visualization and control API.
package web

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"lockmgr/internal/engine"
)

// RunRequest configures a web workload run.
type RunRequest struct {
	Profile    string `json:"profile"`
	Seed       int64  `json:"seed"`
	Txns       int    `json:"txns"`
	Threshold  int    `json:"threshold"`
	MaxMemMB   int64  `json:"maxMemMB"`
	TimeoutMS  int64  `json:"timeoutMs"`
	Continuous bool   `json:"continuous"` // waves until stopped (default true)
}

// App holds the current engine and the continuous wave loop.
type App struct {
	mu         sync.Mutex
	eng        *engine.Engine
	waveCancel context.CancelFunc
	waveWg     sync.WaitGroup
	active     atomic.Bool
}

// NewApp creates an app with an idle engine (full hierarchy visible).
func NewApp() *App {
	a := &App{}
	a.eng = engine.New(engine.DefaultConfig())
	return a
}

// Handler returns the HTTP handler with all routes.
func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/state", a.handleState)
	mux.HandleFunc("POST /api/run", a.handleRun)
	mux.HandleFunc("POST /api/stop", a.handleStop)
	mux.HandleFunc("POST /api/reset", a.handleReset)
	mux.HandleFunc("GET /api/meta", a.handleMeta)
	mux.Handle("GET /", staticHandler())
	return logging(mux)
}

func logging(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *App) handleMeta(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{
		"profiles": []map[string]string{
			{"id": "stress", "name": "固定种子随机压测 (60事务·主表集中)"},
			{"id": "deadlock-demo", "name": "经典死锁演示 (4对确定性环)"},
			{"id": "timeout-demo", "name": "等锁超时保锁演示"},
			{"id": "escalation-demo", "name": "升级成功+冲突放弃"},
			{"id": "pressure", "name": "锁表内存压力升级"},
		},
		"modes": []string{"IS", "IX", "S", "U", "SIX", "X"},
	})
}

func (a *App) handleState(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	eng := a.eng
	a.mu.Unlock()
	if eng == nil {
		writeJSON(w, 200, map[string]any{"running": false})
		return
	}
	st := eng.State()
	st.Running = a.active.Load()
	writeJSON(w, 200, st)
}

func (a *App) handleRun(w http.ResponseWriter, r *http.Request) {
	var req RunRequest
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Profile == "" {
		req.Profile = "stress"
	}
	if req.Seed == 0 {
		req.Seed = 20261203
	}
	if req.Txns <= 0 {
		req.Txns = 60
	}
	if req.Threshold <= 0 {
		req.Threshold = 12
	}

	cfg := buildConfig(req)
	scripts := buildScripts(req, 0, cfg)

	a.mu.Lock()
	a.stopWaveLocked()
	old := a.eng
	eng := engine.New(cfg)
	eng.Start()
	a.eng = eng
	ctx, cancel := context.WithCancel(context.Background())
	a.waveCancel = cancel
	a.active.Store(true)
	a.waveWg.Add(1)
	go a.waveLoop(ctx, eng, req, cfg)
	a.mu.Unlock()

	// Tear down the previous engine outside the lock.
	if old != nil && old != eng {
		go func(e *engine.Engine) {
			defer func() { _ = recover() }()
			e.Shutdown()
		}(old)
	}
	writeJSON(w, 200, map[string]any{"ok": true, "profile": req.Profile, "scripts": len(scripts)})
}

func (a *App) handleStop(w http.ResponseWriter, r *http.Request) {
	a.stopWave()
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleReset(w http.ResponseWriter, r *http.Request) {
	a.stopWave()
	a.mu.Lock()
	old := a.eng
	a.eng = engine.New(engine.DefaultConfig())
	a.mu.Unlock()
	if old != nil {
		go old.Shutdown()
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

// stopWave cancels the wave loop and waits for it.
func (a *App) stopWave() {
	a.mu.Lock()
	cancel := a.waveCancel
	a.waveCancel = nil
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.waveWg.Wait()
	a.active.Store(false)
}

// stopWaveLocked cancels the previous wave while holding a.mu; the caller
// replaces a.eng and starts a new loop. Wait happens in stopWave style by the
// caller? Here we only cancel; the wave goroutine exits on its own and its
// wg is waited via waveWg in stopWave. For run replacement we wait below.
func (a *App) stopWaveLocked() {
	if a.waveCancel != nil {
		a.waveCancel()
		a.waveCancel = nil
	}
}

func (a *App) waveLoop(ctx context.Context, eng *engine.Engine, req RunRequest, cfg engine.Config) {
	defer a.waveWg.Done()
	wave := 0
	for {
		scripts := buildScripts(req, wave, cfg)
		if len(scripts) == 0 {
			return
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			eng.RunBatch(ctx, scripts)
		}()
		select {
		case <-ctx.Done():
			<-done
			return
		case <-done:
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(700 * time.Millisecond):
		}
		wave++
	}
}

func buildConfig(req RunRequest) engine.Config {
	cfg := engine.DefaultConfig()
	cfg.Seed = req.Seed
	cfg.Profile = req.Profile
	switch req.Profile {
	case "deadlock-demo":
		cfg.EscalationThreshold = 1_000_000
		cfg.RequestTimeout = 800 * time.Millisecond
		cfg.DetectInterval = 15 * time.Millisecond
	case "timeout-demo":
		cfg.RequestTimeout = 400 * time.Millisecond
		cfg.EscalationThreshold = 1_000_000
	case "escalation-demo":
		cfg.EscalationThreshold = 4
		cfg.EscalationTimeout = 150 * time.Millisecond
		cfg.RequestTimeout = 800 * time.Millisecond
	case "pressure":
		cfg.Tables = []engine.TableSpec{{Name: "bags", Rows: 260, RowsPerPage: 50}}
		cfg.EscalationThreshold = 1_000_000
		cfg.EscalationTimeout = 200 * time.Millisecond
		cfg.MaxMemBytes = 80_000
		cfg.MemHighWater = 0.7
		cfg.PressureInterval = 20 * time.Millisecond
		cfg.RequestTimeout = 400 * time.Millisecond
	default: // stress
		cfg.EscalationThreshold = req.Threshold
		if req.Threshold <= 0 {
			cfg.EscalationThreshold = 12
		}
		cfg.EscalationTimeout = 400 * time.Millisecond
		cfg.RequestTimeout = 800 * time.Millisecond
		cfg.DetectInterval = 20 * time.Millisecond
		if req.MaxMemMB > 0 {
			cfg.MaxMemBytes = req.MaxMemMB * 1024 * 1024
		}
		if req.TimeoutMS > 0 {
			cfg.RequestTimeout = time.Duration(req.TimeoutMS) * time.Millisecond
		}
	}
	return cfg
}

func buildScripts(req RunRequest, wave int, cfg engine.Config) []*engine.Script {
	offset := int64(wave) * 100000
	switch req.Profile {
	case "deadlock-demo":
		ss := engine.DemoDeadlock(cfg.Tables)
		for _, s := range ss {
			s.ID += offset
		}
		return ss
	case "timeout-demo":
		ss := engine.DemoTimeout(cfg.Tables, 150*time.Millisecond)
		for _, s := range ss {
			s.ID += offset
		}
		return ss
	case "escalation-demo":
		var ss []*engine.Script
		ss = append(ss, engine.DemoEscalationConflict(cfg.Tables, 150*time.Millisecond)...)
		ss = append(ss, engine.DemoEscalationOK(cfg.Tables)...)
		for _, s := range ss {
			s.ID += offset
		}
		return ss
	case "pressure":
		return engine.DemoMemoryPressure("bags", 6, 40, 70)
	default:
		seed := req.Seed + int64(wave)*1009
		n := req.Txns
		if n <= 0 {
			n = 80
		}
		ss := engine.GenerateStress(engine.GenConfig{
			Seed: seed, Txns: n, StepsMin: 12, StepsMax: 24,
			Tables: cfg.Tables, HotRows: 24, HotProb: 0.3,
			PauseMaxMS: 3, AbortProb: 0.02, CoarseProb: 0.06,
		})
		for _, s := range ss {
			s.ID += offset
		}
		return ss
	}
}
