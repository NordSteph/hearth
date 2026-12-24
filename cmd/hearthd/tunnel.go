package main

import (
	"context"
	"path/filepath"
	"sync"

	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/tunnel"
	"github.com/NordSteph/hearth/internal/tunnel/bin"
	"github.com/NordSteph/hearth/internal/web"
)

// ensureCloudflared скачивает (или переиспользует из кэша) запиненный
// бинарник cloudflared в <dir>/bin и возвращает его путь. Пакетная
// переменная — чтобы тесты подменяли её стабом без реальной сети.
var ensureCloudflared = func(ctx context.Context, dir string) (string, error) {
	dl := &bin.Downloader{Dir: filepath.Join(dir, "bin")}
	return dl.Ensure(ctx)
}

// tunnelState — потокобезопасное состояние туннеля, разделяемое между
// го-рутиной запуска и провайдером статус-API.
type tunnelState struct {
	mu     sync.Mutex
	status string // "" (до старта), "error", "stopped"
	url    string
	mgr    *tunnel.Manager
	cancel context.CancelFunc
}

func (s *tunnelState) set(status, url string) {
	s.mu.Lock()
	s.status = status
	s.url = url
	s.mu.Unlock()
}

func (s *tunnelState) attach(mgr *tunnel.Manager) {
	s.mu.Lock()
	s.mgr = mgr
	s.mu.Unlock()
}

// get — провайдер статуса для веб-API. Пока менеджер не запущен, отдаёт
// локальный статус; после — актуальное состояние менеджера.
func (s *tunnelState) get() web.TunnelStatus {
	s.mu.Lock()
	mgr, status, url := s.mgr, s.status, s.url
	s.mu.Unlock()
	if mgr != nil {
		return web.TunnelStatus{Status: mgr.Status().String(), URL: mgr.URL()}
	}
	if status == "" {
		return web.TunnelStatus{Status: "starting"}
	}
	return web.TunnelStatus{Status: status, URL: url}
}

func (s *tunnelState) stop() {
	s.mu.Lock()
	mgr, cancel := s.mgr, s.cancel
	s.mu.Unlock()
	if mgr != nil {
		_ = mgr.Stop()
	}
	if cancel != nil {
		cancel()
	}
}

// startTunnel запускает cloudflared quick-tunnel, если tunnel.enabled.
// Возвращает провайдер статуса для API и функцию остановки. Ошибка туннеля
// (скачивание/запуск) не роняет демон: она логируется и видна в статусе
// как "error" (рулинг фазы 2 — так же ведут себя адаптеры).
//
// opts прокидываются в tunnel.Manager (тесты подменяют Launcher и
// backoff-параметры); в проде не передаются.
func startTunnel(cfg *config.Config, logf func(format string, args ...any), opts ...tunnel.Option) (func() web.TunnelStatus, func()) {
	return startTunnelWithHook(cfg, logf, nil, opts...)
}

// startTunnelWithHook — то же, что startTunnel, но дополнительно вызывает
// onURL при каждой смене публичного URL туннеля (первый URL и любая
// последующая смена). onURL может быть nil. Фаза 3 (задача 5): сюда
// подвешены LAN-маяк и WS-уведомление tunnel.url.
func startTunnelWithHook(cfg *config.Config, logf func(format string, args ...any), onURL func(string), opts ...tunnel.Option) (func() web.TunnelStatus, func()) {
	st := &tunnelState{}
	if !cfg.Tunnel.Enabled {
		// Дефолт фазы 3: демон работает ровно как до туннеля.
		return func() web.TunnelStatus { return web.TunnelStatus{Status: "disabled"} }, func() {}
	}
	if cfg.Tunnel.LocalPort <= 0 || cfg.Tunnel.LocalPort > 65535 {
		// config.Load подставляет дефолт из listen_addr; сюда попадаем
		// только при ручно собранном конфиге. Деградируем корректно.
		logf("hearthd: tunnel: invalid local_port %d (expected 1-65535)", cfg.Tunnel.LocalPort)
		st.set("error", "")
		return st.get, st.stop
	}

	ctx, cancel := context.WithCancel(context.Background())
	st.mu.Lock()
	st.cancel = cancel
	st.mu.Unlock()

	go func() {
		binPath := cfg.Tunnel.BinPath
		if binPath == "" {
			p, err := ensureCloudflared(ctx, cfg.DataDir)
			if err != nil {
				if ctx.Err() != nil {
					st.set("stopped", "")
					return
				}
				logf("hearthd: tunnel: binary download failed: %v", err)
				st.set("error", "")
				return
			}
			binPath = p
			logf("hearthd: tunnel: binary ready at %s", binPath)
		}

		mgrOpts := append([]tunnel.Option{
			tunnel.WithLauncher(tunnel.ExecLauncher{Bin: binPath, Protocol: cfg.Tunnel.Protocol}),
			// Состояние туннеля (URL + pid) — для переподдержания после
			// рестарта демона: живой «осиротевший» cloudflared переживает
			// перезапуск вместе со своим trycloudflare-URL (фаза 3, задача 3).
			tunnel.WithStateFile(filepath.Join(cfg.DataDir, "tunnel.json")),
		}, opts...)
		mgr := tunnel.New(cfg.Tunnel.LocalPort, mgrOpts...)
		mgr.OnURLChange(func(url string) {
			logf("hearthd: tunnel public URL: %s", url)
			if onURL != nil {
				onURL(url)
			}
		})
		if err := mgr.Start(ctx); err != nil {
			if ctx.Err() != nil {
				st.set("stopped", "")
				return
			}
			logf("hearthd: tunnel: start failed: %v", err)
			st.set("error", "")
			return
		}
		st.attach(mgr)
		logf("hearthd: tunnel: started (local port %d)", cfg.Tunnel.LocalPort)
	}()

	return st.get, st.stop
}
