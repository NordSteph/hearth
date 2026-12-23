package main

import (
	"context"
	"sync"

	"github.com/NordSteph/hearth/internal/beacon"
	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/web"
)

// tunnelRuntime управляет жизненным циклом туннеля демона: стартует при
// запуске (если туннель включён в конфиге) и в рантайме после согласия
// пользователя в мастере первого запуска (фаза 5, §5.4 шаг 3). Старт
// идемпотентен; Stop гасит туннель и LAN-маяк при остановке демона.
type tunnelRuntime struct {
	mu       sync.Mutex
	cfg      *config.Config
	logf     func(string, ...any)
	onURL    func(url string)
	started  bool
	statusFn func() web.TunnelStatus
	stopFn   func()
	bcn      *beacon.Beacon
	bcnStop  context.CancelFunc
	// starter, если задан, подменяет реальный запуск — для тестов.
	starter func()
}

func newTunnelRuntime(cfg *config.Config, logf func(string, ...any), onURL func(string)) *tunnelRuntime {
	return &tunnelRuntime{cfg: cfg, logf: logf, onURL: onURL}
}

// EnsureStarted запускает туннель и LAN-маяк, если туннель включён и ещё
// не запущен. Вызывается из run() при старте и как consent-hook мастера.
func (rt *tunnelRuntime) EnsureStarted() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.started {
		return
	}
	if rt.cfg == nil || !rt.cfg.Tunnel.Enabled {
		return
	}
	rt.started = true
	if rt.starter != nil {
		rt.starter()
		return
	}
	rt.bcn = newBeacon(rt.cfg)
	ctx, cancel := context.WithCancel(context.Background())
	rt.bcnStop = cancel
	go rt.bcn.Start(ctx)
	statusFn, stopFn := startTunnelWithHook(rt.cfg, rt.logf, func(url string) {
		if rt.bcn != nil {
			rt.bcn.Announce(url)
		}
		if rt.onURL != nil {
			rt.onURL(url)
		}
	})
	rt.statusFn = statusFn
	rt.stopFn = stopFn
}

// Status — текущее состояние туннеля для статус-API (GET /api/server/state).
func (rt *tunnelRuntime) Status() web.TunnelStatus {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.statusFn == nil {
		return web.TunnelStatus{Status: "disabled"}
	}
	return rt.statusFn()
}

// Stop гасит туннель и маяк (вызов при остановке демона).
func (rt *tunnelRuntime) Stop() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.stopFn != nil {
		rt.stopFn()
	}
	if rt.bcnStop != nil {
		rt.bcnStop()
	}
	if rt.bcn != nil {
		rt.bcn.Close()
	}
}
