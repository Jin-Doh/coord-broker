package daemon

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/agclient"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// Module is a pluggable lifecycle component supervised by Daemon (`coord-broker daemon run`).
type Module interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// Config configures a unified coord-broker Daemon supervisor.
type Config struct {
	LockPath        string
	SockPath        string
	Store           *store.Store
	Bus             *EventBus
	LSRegistry      *agclient.LSEndpointRegistry
	OperatorPub     ed25519.PublicKey
	Modules         []Module
	ShutdownTimeout time.Duration
	Version         string
}

// HealthStatus is returned by both /healthz HTTP handler and HEALTHZ UDS RPC.
type HealthStatus struct {
	OK            bool     `json:"ok"`
	Status        string   `json:"status"`
	Version       string   `json:"version,omitempty"`
	UptimeSec     float64  `json:"uptime_sec"`
	SockPath      string   `json:"sock_path,omitempty"`
	Modules       []string `json:"modules"`
	DroppedEvents uint64   `json:"dropped_events"`
	LSReady       bool     `json:"ls_ready"`
}

// Daemon supervises the singleton flock, UDS RPC server, EventBus, and pluggable modules.
type Daemon struct {
	cfg     Config
	bus     *EventBus
	rpc     *RPCServer
	mu      sync.Mutex
	lock    *LockFile
	ln      net.Listener
	modules []Module
	started []Module
	running bool
	startAt time.Time
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// New constructs a Daemon supervisor.
func New(cfg Config) (*Daemon, error) {
	if cfg.LockPath == "" {
		return nil, errors.New("daemon: LockPath is required")
	}
	if cfg.SockPath == "" {
		return nil, errors.New("daemon: SockPath is required")
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	bus := cfg.Bus
	if bus == nil {
		bus = NewEventBus(128)
	}
	d := &Daemon{
		cfg:     cfg,
		bus:     bus,
		modules: append([]Module(nil), cfg.Modules...),
	}
	d.rpc = NewRPCServer(cfg.Store, bus, cfg.OperatorPub, d.HealthSnapshot)
	return d, nil
}

// Bus returns the daemon's in-process EventBus.
func (d *Daemon) Bus() *EventBus {
	return d.bus
}

// RPC returns the daemon's UDS RPCServer so callers can register additional module handlers.
func (d *Daemon) RPC() *RPCServer {
	return d.rpc
}

// RegisterModule appends a module before Start is called.
func (d *Daemon) RegisterModule(m Module) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.running {
		return errors.New("daemon: cannot register module while running")
	}
	if m == nil {
		return errors.New("daemon: module is nil")
	}
	d.modules = append(d.modules, m)
	return nil
}

// Start acquires the flock singleton, cleans up stale UDS socket, listens 0660,
// starts the RPC accept loop, and starts all registered modules in order.
func (d *Daemon) Start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.running {
		return errors.New("daemon: already started")
	}

	lock, err := AcquireLock(d.cfg.LockPath)
	if err != nil {
		return err
	}
	cleanupLock := func() {
		_ = lock.Release()
	}

	if err := CleanupStaleSocket(d.cfg.SockPath); err != nil {
		cleanupLock()
		return err
	}
	ln, err := net.Listen("unix", d.cfg.SockPath)
	if err != nil {
		cleanupLock()
		return fmt.Errorf("listen unix %q: %w", d.cfg.SockPath, err)
	}
	if err := os.Chmod(d.cfg.SockPath, 0o660); err != nil {
		_ = ln.Close()
		_ = os.Remove(d.cfg.SockPath)
		cleanupLock()
		return fmt.Errorf("chmod unix socket %q: %w", d.cfg.SockPath, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	d.lock = lock
	d.ln = ln
	d.cancel = cancel
	d.started = d.started[:0]

	for _, m := range d.modules {
		if err := m.Start(runCtx); err != nil {
			// Roll back already-started modules in reverse order.
			d.stopModulesLocked(d.started)
			d.started = nil
			cancel()
			_ = ln.Close()
			_ = os.Remove(d.cfg.SockPath)
			cleanupLock()
			d.ln = nil
			d.lock = nil
			d.cancel = nil
			return fmt.Errorf("start module %q: %w", m.Name(), err)
		}
		d.started = append(d.started, m)
	}

	d.running = true
	d.startAt = time.Now().UTC()

	d.wg.Add(1)
	go d.acceptLoop(runCtx, ln)
	return nil
}

func (d *Daemon) acceptLoop(ctx context.Context, ln net.Listener) {
	defer d.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		d.wg.Add(1)
		go func(c net.Conn) {
			defer d.wg.Done()
			d.rpc.ServeConn(ctx, c)
		}(conn)
	}
}

func (d *Daemon) stopModulesLocked(mods []Module) {
	for i := len(mods) - 1; i >= 0; i-- {
		sctx, cancel := context.WithTimeout(context.Background(), d.cfg.ShutdownTimeout)
		_ = mods[i].Stop(sctx)
		cancel()
	}
}

// Stop gracefully stops modules in reverse order, closes the UDS socket, and releases the flock.
func (d *Daemon) Stop(ctx context.Context) error {
	d.mu.Lock()
	if !d.running {
		d.mu.Unlock()
		return nil
	}
	d.running = false
	cancel := d.cancel
	ln := d.ln
	lock := d.lock
	mods := append([]Module(nil), d.started...)
	d.started = nil
	d.cancel = nil
	d.ln = nil
	d.lock = nil
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	_ = os.Remove(d.cfg.SockPath)

	var firstErr error
	for i := len(mods) - 1; i >= 0; i-- {
		stopCtx := ctx
		var stopCancel context.CancelFunc
		if _, hasDL := ctx.Deadline(); !hasDL {
			stopCtx, stopCancel = context.WithTimeout(ctx, d.cfg.ShutdownTimeout)
		}
		if err := mods[i].Stop(stopCtx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("stop module %q: %w", mods[i].Name(), err)
		}
		if stopCancel != nil {
			stopCancel()
		}
	}

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d.cfg.ShutdownTimeout):
	}

	if lock != nil {
		if err := lock.Release(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Run starts the daemon, blocks until ctx is canceled, and then shuts down gracefully.
func (d *Daemon) Run(ctx context.Context) error {
	if err := d.Start(ctx); err != nil {
		return err
	}
	<-ctx.Done()
	stopCtx, cancel := context.WithTimeout(context.Background(), d.cfg.ShutdownTimeout)
	defer cancel()
	return d.Stop(stopCtx)
}

// HealthSnapshot returns the current daemon health snapshot.
func (d *Daemon) HealthSnapshot() HealthStatus {
	d.mu.Lock()
	running := d.running
	startAt := d.startAt
	names := make([]string, 0, len(d.started))
	for _, m := range d.started {
		names = append(names, m.Name())
	}
	d.mu.Unlock()

	status := "stopped"
	var uptime float64
	if running {
		status = "ok"
		uptime = time.Since(startAt).Seconds()
	}
	lsReady := false
	if d.cfg.LSRegistry != nil {
		_, lsReady = d.cfg.LSRegistry.Get()
	}
	return HealthStatus{
		OK:            running,
		Status:        status,
		Version:       d.cfg.Version,
		UptimeSec:     uptime,
		SockPath:      d.cfg.SockPath,
		Modules:       names,
		DroppedEvents: d.bus.DroppedCount(),
		LSReady:       lsReady,
	}
}

// HealthzHandler exposes daemon health as an HTTP JSON endpoint (200 ok / 503 stopped).
func (d *Daemon) HealthzHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		snap := d.HealthSnapshot()
		w.Header().Set("Content-Type", "application/json")
		if snap.OK {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(snap)
	})
}
