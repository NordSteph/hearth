// Command hearthd is the Hearth daemon gateway: it wires the config,
// store, pairing service, adapter registry, hub and web server into a
// single process and serves them on cfg.ListenAddr.
//
// Phase 2 (Task 5): adapters are built from the structured "adapters"
// config section (mock | hermes | openclaw). A construction error of one
// adapter never crashes the daemon: it is logged (without secrets) and
// skipped; the remaining adapters still register. Startup discovery runs
// in a goroutine and only logs liveness — registration does not depend
// on it.
//
// Graceful shutdown (controller ruling, Task 7): SIGINT/SIGTERM trigger
// http.Server.Shutdown with a ~5s timeout, then store.Close() runs and
// the process exits 0.
//
// Phase 3 (Task 2): the cloudflared quick tunnel is wired from the
// "tunnel" config section (disabled by default). The pinned binary is
// downloaded and cached by internal/tunnel/bin; a tunnel failure is logged
// and surfaced via the "tunnel" field of GET /api/server/state without
// crashing the daemon.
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
	"strings"
	"syscall"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/hermes"
	"github.com/NordSteph/hearth/internal/adapter/mock"
	"github.com/NordSteph/hearth/internal/adapter/openclaw"
	"github.com/NordSteph/hearth/internal/autostart"
	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/discovery"
	"github.com/NordSteph/hearth/internal/hub"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
	"github.com/NordSteph/hearth/internal/web"
)

// version is overridden at build time; "dev" for local builds.
var version = "dev"

// dbName is the SQLite file created inside the data directory.
const dbName = "hearth.db"

// OpenClaw device identity/token files inside the data directory.
const (
	openclawIdentityFileName = "openclaw-device.json"
	openclawTokenFileName    = "openclaw-device-token.json"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "hearthd:", err)
		os.Exit(1)
	}
}

func run() error {
	showVersion := flag.Bool("version", false, "print version and exit")
	dataDir := flag.String("data-dir", "", "data directory (default %APPDATA%\\Hearth)")
	doInstall := flag.Bool("install", false, "register autostart in the user session and exit")
	doUninstall := flag.Bool("uninstall", false, "remove autostart from the user session and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("hearth", version)
		return nil
	}

	// --install/--uninstall register or remove the daemon for autostart in
	// the user session (HKCU Run key, no admin rights) and exit without
	// starting the daemon.
	if *doInstall || *doUninstall {
		return applyAutostart(*doInstall, *doUninstall)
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
	buildAdapters(cfg, reg)
	startDiscovery(cfg)

	h := hub.New(hub.HubConfig{Pair: ps, Registry: reg, Store: st, PublicAddr: cfg.ListenAddr})
	srv := web.New(h, ps, reg, st, cfg)

	// First launch: with an empty device list, create an owner pair code
	// and seed it into the web holder so the page and QR show something.
	// Without this bootstrap there is no way to obtain the first token:
	// POST /api/pair-code/new is owner-only (chicken-and-egg).
	if err := bootstrapOwner(ps, srv, st); err != nil {
		return err
	}

	// Фаза 3, задача 5 + фаза 5 (§5.4): жизненным циклом туннеля управляет
	// tunnelRuntime — старт при запуске (если туннель включён в конфиге) и в
	// рантайме после согласия в мастере (шаг 3). LAN-маяк «HEARTH1 <url>»
	// (internal/beacon) и WS-уведомление tunnel.url — внутри рантайма.
	// Ошибка туннеля не роняет демон; состояние видно через
	// GET /api/server/state (поле "tunnel").
	rt := newTunnelRuntime(cfg, log.Printf, h.BroadcastTunnelURL)
	rt.EnsureStarted()
	srv.SetTunnelStatus(rt.Status)
	srv.SetTunnelConsentHook(rt.EnsureStarted)
	srv.SetAutostartController(autostartController)
	defer rt.Stop()

	// Два листенера (Hearth v1, этап 2, ТЗ «Безопасность»): публичный
	// (cfg.ListenAddr, уходит в туннель — PWA, хаб, healthz) и админский
	// (cfg.AdminListenAddr, привязан к 127.0.0.1 — админка, мастер, код
	// сопряжения, QR). Админский листенер в туннель не включается.
	adminAddr := cfg.AdminListenAddr
	if adminAddr == "" {
		adminAddr = config.DefaultAdminListenAddr
	}
	publicSrv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: srv.PublicHandler(),
	}
	adminSrv := &http.Server{
		Addr:    adminAddr,
		Handler: srv.AdminHandler(),
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	errCh := make(chan error, 2)
	go func() {
		log.Printf("hearthd %s listening on %s (admin: %s, data dir: %s)", version, cfg.ListenAddr, adminAddr, cfg.DataDir)
		if err := publicSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("public listen: %w", err)
		}
	}()
	go func() {
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("admin listen: %w", err)
		}
	}()

	// Фаза 5, §5.4: первый запуск — автоматически открыть мастер в браузере.
	// Мастер живёт на админском листенере (Hearth v1, этап 2). Ждём, пока
	// порт начнёт принимать соединения, чтобы не открыть страницу раньше
	// демона.
	go func() {
		waitForListen(adminAddr, 3*time.Second)
		maybeOpenWizard(cfg)
	}()

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		log.Printf("hearthd: %s received, shutting down", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var firstErr error
		if err := publicSrv.Shutdown(ctx); err != nil {
			firstErr = fmt.Errorf("shutdown public: %w", err)
		}
		if err := adminSrv.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("shutdown admin: %w", err)
		}
		if firstErr != nil {
			return firstErr
		}
		// store.Close() runs via defer; exit 0 (controller ruling, Task 7).
		return nil
	}
}

// applyAutostart handles --install/--uninstall: it registers or removes the
// hearthd executable for autostart in the user session (HKCU Run key, no
// admin rights) and returns without starting the daemon.
func applyAutostart(doInstall, doUninstall bool) error {
	if doInstall && doUninstall {
		return errors.New("--install and --uninstall are mutually exclusive")
	}
	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable path: %w", err)
	}
	mgr := autostart.NewManager(autostart.NewRegBackend())
	if doInstall {
		if err := mgr.Install(exePath); err != nil {
			return fmt.Errorf("autostart install: %w", err)
		}
		fmt.Printf("autostart registered: %s\n", exePath)
		return nil
	}
	if err := mgr.Uninstall(); err != nil {
		return fmt.Errorf("autostart uninstall: %w", err)
	}
	fmt.Println("autostart removed")
	return nil
}

// autostartController — управление автозапуском из мастера первого запуска
// (фаза 5, §5.4 шаг 1): регистрирует или снимает исполняемый файл демона
// в HKCU Run (без прав администратора). Вызывается через
// POST /api/wizard/autostart.
func autostartController(enable bool) error {
	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable path: %w", err)
	}
	mgr := autostart.NewManager(autostart.NewRegBackend())
	if enable {
		return mgr.Install(exePath)
	}
	return mgr.Uninstall()
}

// buildAdapters constructs every adapter from the structured config and
// registers it in reg. A construction error of ONE adapter never crashes
// the daemon: the error is logged (without secrets — only ENV variable
// NAMES may appear in messages) and that adapter is skipped; the rest
// still register.
func buildAdapters(cfg *config.Config, reg *adapter.Registry) {
	for _, e := range cfg.Agents {
		switch e.Type {
		case config.AdapterTypeMock:
			reg.Register(mock.New())
			log.Printf("hearthd: adapter %q registered (mock)", adapterName(e))
		case config.AdapterTypeHermes:
			a, err := hermes.New(hermes.Config{
				BaseURL:   e.BaseURL,
				APIKeyEnv: e.APIKeyEnv,
				AgentID:   "hermes",
				AgentName: adapterName(e),
			})
			if err != nil {
				// Явная ветка «не роняем демон»: ошибка конструирования
				// одного адаптера — это лог-строка (без секретов) и пропуск.
				log.Printf("hearthd: hermes adapter %q skipped: %v", adapterName(e), err)
				continue
			}
			reg.Register(a)
			log.Printf("hearthd: adapter %q registered (hermes at %s)", adapterName(e), e.BaseURL)
		case config.AdapterTypeOpenClaw:
			// Токен читается из ENV по имени из конфига; пустое значение
			// допустимо (device-only режим). Значение не логируется.
			a, err := openclaw.New(openclaw.AdapterConfig{
				WSURL:        e.BaseURL,
				GatewayToken: os.Getenv(e.TokenEnv),
				IdentityPath: filepath.Join(cfg.DataDir, openclawIdentityFileName),
				TokenPath:    filepath.Join(cfg.DataDir, openclawTokenFileName),
				AgentID:      "openclaw",
				AgentName:    adapterName(e),
			})
			if err != nil {
				// Явная ветка «не роняем демон»: см. ветку hermes выше.
				log.Printf("hearthd: openclaw adapter %q skipped: %v", adapterName(e), err)
				continue
			}
			reg.Register(a)
			log.Printf("hearthd: adapter %q registered (openclaw at %s)", adapterName(e), e.BaseURL)
		default:
			// Достижимо только при ручном конструировании Config:
			// config.Load валидирует type раньше (applyDefaults).
			log.Printf("hearthd: unknown adapter type %q, skipping", e.Type)
		}
	}
}

// adapterName возвращает отображаемое имя адаптера: имя из конфига или
// дефолт типа (совпадает с дефолтами конструкторов адаптеров).
func adapterName(e config.AdapterEntry) string {
	if e.Name != "" {
		return e.Name
	}
	switch e.Type {
	case config.AdapterTypeHermes:
		return "Hermes"
	case config.AdapterTypeOpenClaw:
		return "OpenClaw"
	default:
		return e.Type
	}
}

// startDiscovery probes the configured hermes/openclaw targets in a
// goroutine and logs which ones are alive. Adapter registration does NOT
// depend on discovery: buildAdapters registers every adapter regardless
// of probe outcome; the adapter Status reflects liveness.
func startDiscovery(cfg *config.Config) {
	var targets []discovery.Target
	for _, e := range cfg.Agents {
		if e.Type == config.AdapterTypeMock || e.BaseURL == "" {
			continue
		}
		targets = append(targets, discovery.Target{
			Type:    e.Type,
			Name:    adapterName(e),
			BaseURL: e.BaseURL,
		})
	}
	if len(targets) == 0 {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), discovery.DefaultTimeout+2*time.Second)
		defer cancel()
		alive := discovery.Discover(ctx, targets, discovery.DefaultTimeout)
		if len(alive) == 0 {
			log.Printf("hearthd: discovery: no agents responded (%d targets probed)", len(targets))
			return
		}
		names := make([]string, 0, len(alive))
		for _, a := range alive {
			names = append(names, a.Name+" ("+a.Type+")")
		}
		log.Printf("hearthd: discovery: alive agents: %s", strings.Join(names, ", "))
	}()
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
