// Package app wires the relay together and owns its life cycle: open the
// database, import, start the deliverers and the listeners, and shut down
// in order. The tests start exactly this wiring.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"relay/internal/admin"
	"relay/internal/config"
	"relay/internal/debugsend"
	"relay/internal/deliver"
	"relay/internal/forward"
	"relay/internal/mirror"
	"relay/internal/public"
	"relay/internal/source"
	"relay/internal/store"
)

// ShutdownTimeout is how long running requests and deliveries get to finish.
const ShutdownTimeout = 20 * time.Second

const (
	defaultPollInterval   = 2 * time.Second
	defaultJanitorTick    = 5 * time.Second
	defaultHealthCacheTTL = 2 * time.Second
)

// Options holds what differs between production and tests. The zero value
// is production.
type Options struct {
	Log            *slog.Logger
	Now            func() time.Time
	PollInterval   time.Duration
	JanitorTick    time.Duration
	HealthCacheTTL time.Duration // negative: no caching
	DiskFree       func(dir string) (uint64, error)
	PublicListener net.Listener
	AdminListener  net.Listener
	MirrorQueueLen int // 0: the default of 1000
}

type App struct {
	cfg *config.Config
	o   Options
	log *slog.Logger

	st      *store.Store
	sources *source.Registry
	deliver *deliver.Manager
	mirror  *mirror.Manager
	janitor *deliver.Janitor

	publicSrv *http.Server
	publicLn  net.Listener
	adminSrv  *http.Server // nil when admin_password_hash is not set
	adminLn   net.Listener

	serveErr chan error
	lease    *store.DeliveryLease
	bgCancel context.CancelFunc
	bg       sync.WaitGroup
}

// New opens the database, performs the one-time import and prepares all
// parts. Nothing listens or delivers until Start.
func New(ctx context.Context, cfg *config.Config, o Options) (*App, error) {
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.PollInterval <= 0 {
		o.PollInterval = defaultPollInterval
	}
	if o.JanitorTick <= 0 {
		o.JanitorTick = defaultJanitorTick
	}
	if o.HealthCacheTTL == 0 {
		o.HealthCacheTTL = defaultHealthCacheTTL
	}
	if o.DiskFree == nil {
		o.DiskFree = public.DiskFree
	}
	a := &App{cfg: cfg, o: o, log: o.Log, serveErr: make(chan error, 2)}

	st, err := store.Open(ctx, cfg.DBPath, cfg.DatabaseKey)
	if err != nil {
		return nil, err
	}
	a.st = st
	if len(cfg.DatabaseKey) == 0 {
		o.Log.Warn("queue database is stored without encryption")
	}
	box, err := source.NewBox(cfg.RelaySecret)
	if err != nil {
		st.Close()
		return nil, err
	}
	a.sources = source.NewRegistry(st, box, o.Now, o.Log)
	if _, err := a.sources.Import(ctx, cfg.Sources); err != nil {
		st.Close()
		return nil, err
	}
	if err := a.sources.Reload(ctx); err != nil {
		st.Close()
		return nil, fmt.Errorf("could not load sources: %w", err)
	}

	reject := make(map[int]bool, len(cfg.RejectStatuses))
	for _, s := range cfg.RejectStatuses {
		reject[s] = true
	}
	a.deliver = deliver.NewManager(deliver.Options{
		Store:        st,
		Sources:      a.sources,
		Client:       forward.NewClient(cfg.DeliverTimeout, false),
		RelaySecret:  []byte(cfg.RelaySecret),
		Backoff:      cfg.Backoff,
		Reject:       reject,
		Timeout:      cfg.DeliverTimeout,
		PollInterval: o.PollInterval,
		Now:          o.Now,
		Log:          o.Log,
	})
	a.sources.Subscribe(a.deliver.Sync)

	janitorOptions := deliver.JanitorOptions{
		Store:      st,
		KeepDays:   cfg.KeepDays,
		AlertURL:   cfg.AlertURL,
		AlertAfter: time.Duration(cfg.AlertAfterSeconds) * time.Second,
		Client:     forward.NewClient(15*time.Second, false),
		Tick:       o.JanitorTick,
		Now:        o.Now,
		Log:        o.Log,
	}

	a.mirror = mirror.NewManager(mirror.Options{
		Store: st, Sources: a.sources, RelaySecret: []byte(cfg.RelaySecret), MirrorSecret: []byte(cfg.MirrorSecret),
		QueueLen: o.MirrorQueueLen, Now: o.Now, Log: o.Log,
	})
	handler := public.NewHandler(public.Options{
		Mirror:                    a.mirror,
		Sources:                   a.sources,
		Store:                     st,
		Waker:                     a.deliver,
		Client:                    forward.NewClient(0, true),
		RelaySecret:               []byte(cfg.RelaySecret),
		MaxBodyBytes:              cfg.MaxBodyBytes,
		MaxActiveReceives:         cfg.MaxActiveReceives,
		RequireSourceVerification: cfg.RequireSourceVerification,
		MaxSourcePendingBytes:     cfg.MaxSourcePendingBytes,
		MaxPendingBytes:           cfg.MaxPendingBytes,
		PassthroughTimeout:        cfg.PassthroughTimeout,
		DataDir:                   filepath.Dir(cfg.DBPath),
		DiskFree:                  o.DiskFree,
		HealthCacheTTL:            o.HealthCacheTTL,
		TrustedProxies:            cfg.TrustedProxies,
		Now:                       o.Now,
		Log:                       o.Log,
	})
	a.publicSrv = &http.Server{
		Handler:           handler,
		MaxHeaderBytes:    64 << 10,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		// Covers reading the body, a full passthrough and writing the answer;
		// a shorter value would cut the connection instead of answering 502.
		WriteTimeout: 60*time.Second + cfg.PassthroughTimeout + 15*time.Second,
		IdleTimeout:  15 * time.Second,
		ErrorLog:     slog.NewLogLogger(o.Log.Handler(), slog.LevelWarn),
	}
	if cfg.AdminPasswordHash != "" {
		adminHandler, err := admin.New(admin.Options{
			Cfg: cfg, Store: st, Sources: a.sources, Deliver: a.deliver, Mirror: a.mirror, Now: o.Now, Log: o.Log,
			IntakeStats: handler.IntakeStats, Debug: debugsend.New(st, cfg.DebugAllowedHosts, []byte(cfg.RelaySecret), o.Now),
		})
		if err != nil {
			st.Close()
			return nil, fmt.Errorf("could not initialize admin interface: %w", err)
		}
		janitorOptions.SampleQueue = adminHandler.RecordQueueSample
		a.adminSrv = &http.Server{
			Handler:           adminHandler,
			MaxHeaderBytes:    64 << 10,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			// The test screen waits for one delivery attempt before it answers.
			WriteTimeout: cfg.DeliverTimeout + 45*time.Second,
			IdleTimeout:  120 * time.Second,
			ErrorLog:     slog.NewLogLogger(o.Log.Handler(), slog.LevelWarn),
		}
	}
	a.janitor = deliver.NewJanitor(janitorOptions)
	return a, nil
}

// AdminAddr is the address of the admin listener, or "" when it is off.
func (a *App) AdminAddr() string {
	if a.adminLn == nil {
		return ""
	}
	return a.adminLn.Addr().String()
}

// Sources gives access to the register (used by the admin interface and tests).
func (a *App) Sources() *source.Registry { return a.sources }

// Store gives access to the database layer.
func (a *App) Store() *store.Store { return a.st }

// PublicAddr is the address the public listener is bound to.
func (a *App) PublicAddr() string {
	if a.publicLn == nil {
		return ""
	}
	return a.publicLn.Addr().String()
}

// Start begins listening and delivering. Pending events from an earlier run
// continue by themselves: the deliverers read their queue from the database.
func (a *App) Start() error {
	ln := a.o.PublicListener
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", a.cfg.Listen); err != nil {
			return fmt.Errorf("could not start public listener on %s: %w", a.cfg.Listen, err)
		}
	}
	ln = limitListener(ln, 64)
	a.publicLn = ln
	aln := a.o.AdminListener
	if a.adminSrv != nil && aln == nil {
		var err error
		if aln, err = net.Listen("tcp", a.cfg.AdminListen); err != nil {
			ln.Close()
			return fmt.Errorf("could not start admin listener on %s: %w", a.cfg.AdminListen, err)
		}
	}
	if aln != nil {
		aln = limitListener(aln, 32)
	}
	a.adminLn = aln

	lease, err := store.AcquireDeliveryLease(a.cfg.DBPath)
	if err != nil {
		ln.Close()
		if aln != nil {
			aln.Close()
		}
		return err
	}
	a.lease = lease

	bgCtx, cancel := context.WithCancel(context.Background())
	a.bgCancel = cancel
	a.deliver.Sync(a.sources.All())
	a.bg.Go(func() { a.janitor.Run(bgCtx) })
	a.bg.Go(func() {
		if err := a.publicSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			a.serveErr <- fmt.Errorf("public listener stopped: %w", err)
		}
	})
	a.log.Info("relay started", "public", ln.Addr().String(), "sources", len(a.sources.All()))
	if a.adminSrv == nil {
		a.log.Warn("admin interface disabled: ADMIN_PASSWORD_HASH is not configured")
		return nil
	}
	a.bg.Go(func() {
		if err := a.adminSrv.Serve(aln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			a.serveErr <- fmt.Errorf("admin listener stopped: %w", err)
		}
	})
	a.log.Info("admin interface started", "address", aln.Addr().String())
	return nil
}

// Shutdown stops accepting requests, lets running requests and deliveries
// finish until ctx ends, and closes the database last, so that every
// answered webhook has its row and every finished delivery its status.
func (a *App) Shutdown(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := a.publicSrv.Shutdown(ctx); err != nil {
			a.publicSrv.Close()
		}
	})
	if a.adminSrv != nil {
		wg.Go(func() {
			if err := a.adminSrv.Shutdown(ctx); err != nil {
				a.adminSrv.Close()
			}
		})
	}
	wg.Go(func() { a.deliver.Shutdown(ctx) })
	if a.bgCancel != nil {
		a.bgCancel()
	}
	a.mirror.Shutdown()
	wg.Wait()
	a.bg.Wait()
	closeErr := a.st.Close()
	if a.lease != nil {
		closeErr = errors.Join(closeErr, a.lease.Close())
	}
	return closeErr
}

// Run starts the relay and blocks until ctx ends (SIGTERM), then shuts down
// within ShutdownTimeout.
func Run(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	a, err := New(ctx, cfg, Options{Log: log})
	if err != nil {
		return err
	}
	if err := a.Start(); err != nil {
		a.st.Close()
		return err
	}
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-a.serveErr:
	}
	log.Info("shutdown started: waiting for in-flight requests and deliveries", "max_seconds", int(ShutdownTimeout/time.Second))
	sctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	err = a.Shutdown(sctx)
	log.Info("relay stopped")
	return errors.Join(serveErr, err)
}
