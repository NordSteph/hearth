package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/tunnel"
	"github.com/NordSteph/hearth/internal/web"
)

// Тесты wiring'а туннеля (фаза 3). Сеть и настоящий cloudflared не
// используются: Launcher подменяется фейком, ensureCloudflared — стабом.

// fakeLauncher — Launcher для тестов: печатает фиксированный URL и
// «висит» до Kill.
type fakeLauncher struct {
	url string // домен trycloudflare; пустой — URL не печатать
	err error  // если задан, Launch возвращает эту ошибку
}

func (f fakeLauncher) Launch(ctx context.Context, targetURL string, onURL func(string)) (tunnel.Process, error) {
	if f.err != nil {
		return nil, f.err
	}
	p := &fakeProcess{done: make(chan struct{})}
	if f.url != "" {
		onURL("https://" + f.url)
	}
	return p, nil
}

type fakeProcess struct {
	once sync.Once
	done chan struct{}
}

func (p *fakeProcess) Wait() error { <-p.done; return nil }

func (p *fakeProcess) Kill() error {
	p.once.Do(func() { close(p.done) })
	return nil
}

// logCapture перехватывает строки лога (под мьютексом — горутина туннеля
// логирует асинхронно).
type logCapture struct {
	mu    sync.Mutex
	lines []string
}

func (l *logCapture) printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logCapture) contains(substr string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.lines {
		if strings.Contains(s, substr) {
			return true
		}
	}
	return false
}

// testTunnelOpts — быстрые backoff-параметры, чтобы тесты не ждали реальных
// задержек супервизии.
func testTunnelOpts() []tunnel.Option {
	return []tunnel.Option{
		tunnel.WithBackoff(time.Millisecond, 2*time.Millisecond),
		tunnel.WithJitter(func(d time.Duration) time.Duration { return 0 }),
		tunnel.WithURLTimeout(10 * time.Second),
	}
}

// waitTunnelStatus ждёт появления ожидаемого статуса (до 10 секунд).
func waitTunnelStatus(t *testing.T, statusFn func() web.TunnelStatus, want, url string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		st := statusFn()
		if st.Status == want && (url == "" || st.URL == url) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("tunnel status never reached %q (url %q), last: %+v", want, url, statusFn())
}

func TestStartTunnel_Disabled(t *testing.T) {
	cfg := &config.Config{ListenAddr: "127.0.0.1:8787", DataDir: t.TempDir()}
	statusFn, stopFn := startTunnel(cfg, func(string, ...any) {})
	defer stopFn()
	st := statusFn()
	if st.Status != "disabled" || st.URL != "" {
		t.Errorf("status = %+v, want disabled with empty URL", st)
	}
}

func TestStartTunnel_FakeLauncherSmoke(t *testing.T) {
	cfg := &config.Config{
		ListenAddr: "127.0.0.1:8787",
		DataDir:    t.TempDir(),
		Tunnel:     config.TunnelConfig{Enabled: true, BinPath: "fake-cloudflared", LocalPort: 8787},
	}
	logs := &logCapture{}
	opts := append(testTunnelOpts(), tunnel.WithLauncher(fakeLauncher{url: "abc-xyz.trycloudflare.com"}))
	statusFn, stopFn := startTunnel(cfg, logs.printf, opts...)

	waitTunnelStatus(t, statusFn, "online", "https://abc-xyz.trycloudflare.com")
	if !logs.contains("abc-xyz.trycloudflare.com") {
		t.Errorf("public URL not logged: %v", logs.lines)
	}

	stopFn()
	waitTunnelStatus(t, statusFn, "stopped", "")
}

func TestStartTunnel_DownloadErrorReported(t *testing.T) {
	orig := ensureCloudflared
	t.Cleanup(func() { ensureCloudflared = orig })
	ensureCloudflared = func(ctx context.Context, dir string) (string, error) {
		return "", errors.New("simulated download failure")
	}
	cfg := &config.Config{
		ListenAddr: "127.0.0.1:8787",
		DataDir:    t.TempDir(),
		// Без BinPath — сценарий скачивания.
		Tunnel: config.TunnelConfig{Enabled: true, LocalPort: 8787},
	}
	logs := &logCapture{}
	statusFn, stopFn := startTunnel(cfg, logs.printf)
	defer stopFn()
	waitTunnelStatus(t, statusFn, "error", "")
	if !logs.contains("simulated download failure") {
		t.Errorf("download error not logged: %v", logs.lines)
	}
}

func TestStartTunnel_LauncherErrorReported(t *testing.T) {
	cfg := &config.Config{
		ListenAddr: "127.0.0.1:8787",
		DataDir:    t.TempDir(),
		Tunnel:     config.TunnelConfig{Enabled: true, BinPath: "fake-cloudflared", LocalPort: 8787},
	}
	logs := &logCapture{}
	opts := append(testTunnelOpts(), tunnel.WithLauncher(fakeLauncher{err: errors.New("exec: fake failure")}))
	statusFn, stopFn := startTunnel(cfg, logs.printf, opts...)
	defer stopFn()
	waitTunnelStatus(t, statusFn, "error", "")
	if !logs.contains("fake failure") {
		t.Errorf("launcher error not logged: %v", logs.lines)
	}
}

func TestStartTunnel_MissingPortReported(t *testing.T) {
	// LocalPort == 0 недопустим: config.Load подставляет дефолт из
	// listen_addr, но демон обязан деградировать корректно и без сети.
	cfg := &config.Config{ListenAddr: "127.0.0.1:8787", DataDir: t.TempDir(), Tunnel: config.TunnelConfig{Enabled: true}}
	logs := &logCapture{}
	statusFn, stopFn := startTunnel(cfg, logs.printf)
	defer stopFn()
	waitTunnelStatus(t, statusFn, "error", "")
}