// Command hearthd is the Hearth phase-1 daemon gateway: it wires the
// config, store, pairing service, adapter registry, hub and web server
// into a single process and serves them on cfg.ListenAddr.
//
// Graceful shutdown (controller ruling, Task 7): SIGINT/SIGTERM trigger
// http.Server.Shutdown with a ~5s timeout, then store.Close() runs and
// the process exits 0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/mock"
	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/hub"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
	"github.com/NordSteph/hearth/internal/web"
)

// version is overridden at build time; "dev" for local builds.
var version = "dev"

// dbName is the SQLite file created inside the data directory.
const dbName = "hearth.db"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "hearthd:", err)
		os.Exit(1)
	}
}

func run() error {
	showVersion := flag.Bool("version", false, "print version and exit")
	dataDir := flag.String("data-dir", "", "data directory (default %APPDATA%\\Hearth)")
	flag.Parse()

	if *showVersion {
		fmt.Println("hearth", version)
		return nil
	}

	if *dataDir != "" {
		if err := os.Setenv("HEARTH_DATA_DIR", *dataDir); err != nil {
			return err
		}
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	st, err := store.New(filepath.Join(cfg.DataDir, dbName))
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	ps := pairing.New(st)

	reg := adapter.NewRegistry()
	for _, name := range cfg.Adapters {
		switch name {
		case "mock":
			reg.Register(mock.New())
		default:
			log.Printf("hearthd: unknown agent %q, skipping", name)
		}
	}

	h := hub.New(hub.HubConfig{Pair: ps, Registry: reg, Store: st})
	srv := web.New(h, ps, reg, st, cfg)

	// First launch: with an empty device list, create an owner pair code
	// and seed it into the web holder so the page and QR show something.
	// Without this bootstrap there is no way to obtain the first token:
	// POST /api/pair-code/new is owner-only (chicken-and-egg).
	if err := bootstrapOwner(ps, srv, st); err != nil {
		return err
	}

	httpSrv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: srv.Handler(),
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	errCh := make(chan error, 1)
	go func() {
		log.Printf("hearthd %s listening on %s (data dir: %s)", version, cfg.ListenAddr, cfg.DataDir)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("listen: %w", err)
		}
	}()

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		log.Printf("hearthd: %s received, shutting down", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(ctx); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
		// store.Close() runs via defer; exit 0 (controller ruling, Task 7).
		return nil
	}
}

// bootstrapOwner creates an owner pair code on a fresh install (no devices
// in the store) and seeds it into the web server's in-memory holder, so
// the page and QR endpoint have a code to show from the very first launch.
func bootstrapOwner(ps *pairing.Service, srv *web.Server, st *store.Store) error {
	devs, err := st.ListDevices()
	if err != nil {
		return fmt.Errorf("list devices: %w", err)
	}
	if len(devs) > 0 {
		return nil
	}
	code, expiresAt, err := ps.NewCode(store.RoleOwner, "bootstrap")
	if err != nil {
		return fmt.Errorf("bootstrap pair code: %w", err)
	}
	srv.SeedCode(code, expiresAt)
	log.Printf("hearthd: first launch, owner pair code %s (expires %s)", code, expiresAt.Format(time.RFC3339))
	return nil
}
