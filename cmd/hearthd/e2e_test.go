package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/beacon"
	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/hub"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
	"github.com/NordSteph/hearth/internal/tunnel"
	"github.com/NordSteph/hearth/internal/web"
)

// e2e-тест проводки туннеля (фаза 3, задача 5): демон с включённым
// туннелем и фейковым cloudflared доводит публичный URL до всех точек
// входа — статус-API, LAN-маяк и WS-клиенты. Сеть и настоящий
// cloudflared не используются: Launcher подменяется фейком, маяк
// слушает только loopback.

// manualLauncher при запуске ничего не печатает, а выдаёт URL по команде
// теста через канал — имитация появления и смены trycloudflare-URL с
// детерминированным порядком событий.
type manualLauncher struct {
	urls chan string
}

func (l *manualLauncher) Launch(ctx context.Context, _ string, onURL func(string)) (tunnel.Process, error) {
	p := &fakeProcess{done: make(chan struct{})}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case u := <-l.urls:
				onURL("https://" + u)
			}
		}
	}()
	return p, nil
}

// wsSend пишет одно JSON-сообщение в соединение.
func wsSend(t *testing.T, c *websocket.Conn, v map[string]any) {
	t.Helper()
	if err := c.WriteJSON(v); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// wsRead читает одно JSON-сообщение как произвольную карту.
func wsRead(t *testing.T, c *websocket.Conn) map[string]any {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, data, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal %q: %v", data, err)
	}
	return m
}

// wsStr возвращает строковое поле сообщения.
func wsStr(t *testing.T, m map[string]any, key string) string {
	t.Helper()
	v, ok := m[key].(string)
	if !ok {
		t.Fatalf("field %q: want string, got %#v", key, m[key])
	}
	return v
}

// waitAPIURL ждёт (до 10 секунд), пока GET /api/server/state с
// owner-токеном не вернёт ожидаемый публичный URL туннеля.
func waitAPIURL(t *testing.T, hs *httptest.Server, token, wantURL string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequest(http.MethodGet, hs.URL+"/api/server/state", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			var body struct {
				Tunnel web.TunnelStatus `json:"tunnel"`
			}
			err = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if err == nil && body.Tunnel.Status == "online" && body.Tunnel.URL == wantURL {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("GET /api/server/state так и не вернул tunnel.url = %q", wantURL)
}

// TestE2E_TunnelBeaconAndWS: сквозная цепочка с фейковым cloudflared:
// первый URL виден в статус-API, WS-клиент получает tunnel.url; смена
// URL доходит до WS-клиента, LAN-маяка и статус-API (фаза 3, задача 5).
func TestE2E_TunnelBeaconAndWS(t *testing.T) {
	dir := t.TempDir()
	st, err := store.New(filepath.Join(dir, "hearth.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ps := pairing.New(st)
	reg := adapter.NewRegistry()

	// Отложенный handler: порт hs известен только после запуска, а хабу
	// нужен PublicAddr для Origin-проверки (Hearth v1, этап 2).
	var mu sync.Mutex
	var publicHandler http.Handler
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hh := publicHandler
		mu.Unlock()
		if hh == nil {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		hh.ServeHTTP(w, r)
	}))
	defer hs.Close()
	publicAddr := strings.TrimPrefix(hs.URL, "http://")
	h := hub.New(hub.HubConfig{Pair: ps, Registry: reg, Store: st, PublicAddr: publicAddr})
	cfg := &config.Config{
		ListenAddr: "127.0.0.1:0",
		DataDir:    dir,
		Tunnel: config.TunnelConfig{
			Enabled: true, BinPath: "fake-cloudflared", LocalPort: 8787, BeaconPort: 51821,
		},
	}
	srv := web.New(h, ps, reg, st, cfg)
	mu.Lock()
	publicHandler = srv.PublicHandler()
	mu.Unlock()
	// Админский листенер — отдельно от публичного (Hearth v1, этап 2,
	// ТЗ «Безопасность»): /api/server/state и прочие админские маршруты
	// живут здесь.
	adminHS := httptest.NewServer(srv.AdminHandler())
	defer adminHS.Close()

	// UDP-слушатель на loopback — принимает LAN-маяки. Привязан до
	// запуска туннеля, поэтому первый маяк не теряется.
	lc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	port := lc.LocalAddr().(*net.UDPAddr).Port

	bcn := beacon.New(
		beacon.WithHost("127.0.0.1"),
		beacon.WithPort(port),
		beacon.WithInterval(time.Hour), // периодическая рассылка тесту не нужна
	)
	bcnCtx, bcnCancel := context.WithCancel(context.Background())
	go bcn.Start(bcnCtx)
	defer bcnCancel()
	defer bcn.Close()

	url1 := "abc-xyz.trycloudflare.com"
	url2 := "def-uvw.trycloudflare.com"
	logs := &logCapture{}
	launcher := &manualLauncher{urls: make(chan string)}
	statusFn, stopFn := startTunnelWithHook(cfg, logs.printf, func(url string) {
		bcn.Announce(url)
		h.BroadcastTunnelURL(url)
	}, append(testTunnelOpts(), tunnel.WithLauncher(launcher))...)
	defer stopFn()
	srv.SetTunnelStatus(statusFn)

	// 1. WS-клиент: парная метка + аутентификация. URL туннеля ещё нет,
	// поэтому после auth.ok ничего приходить не должно.
	code, _, err := ps.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 5 * time.Second
	// Hearth v1, этап 2: Origin обязателен — собственный loopback-адрес
	// демона.
	hdr := http.Header{}
	hdr.Set("Origin", "http://"+publicAddr)
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(hs.URL, "http")+"/ws", hdr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	wsSend(t, conn, map[string]any{"type": "pair", "code": code, "device_name": "laptop"})
	m := wsRead(t, conn)
	if m["type"] != "pair.ok" {
		t.Fatalf("want pair.ok, got %v", m)
	}
	token := wsStr(t, m, "token")
	wsSend(t, conn, map[string]any{"type": "auth", "token": token})
	if m := wsRead(t, conn); m["type"] != "auth.ok" {
		t.Fatalf("want auth.ok, got %v", m)
	}

	// 2. Первый URL: тест «находит» его cloudflared — статус-API должен
	// показать online с этим адресом.
	launcher.urls <- url1
	waitAPIURL(t, adminHS, token, "https://"+url1)

	// 3. Смена URL: статус-API показывает новый адрес.
	launcher.urls <- url2
	waitAPIURL(t, adminHS, token, "https://"+url2)

	// 4. WS-клиент получает оба tunnel.url: первый и сменённый.
	seen := map[string]bool{}
	deadline := time.Now().Add(10 * time.Second)
	for len(seen) < 2 && time.Now().Before(deadline) {
		m := wsRead(t, conn)
		if m["type"] != "tunnel.url" {
			continue // прочие сообщения протокола в этом сценарии не важны
		}
		seen[wsStr(t, m, "url")] = true
	}
	if !seen["https://"+url1] || !seen["https://"+url2] {
		t.Errorf("WS-клиент не получил оба tunnel.url: %v", seen)
	}

	// 5. LAN-маяки: оба URL в формате «HEARTH1 <url>».
	got := map[string]bool{}
	deadline = time.Now().Add(10 * time.Second)
	for len(got) < 2 && time.Now().Before(deadline) {
		lc.SetReadDeadline(time.Now().Add(5 * time.Second))
		buf := make([]byte, 2048)
		n, _, err := lc.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("read beacon: %v", err)
		}
		payload := string(buf[:n])
		if !strings.HasPrefix(payload, beacon.PayloadPrefix) {
			t.Errorf("маяк без маркера протокола: %q", payload)
			continue
		}
		got[strings.TrimPrefix(payload, beacon.PayloadPrefix)] = true
	}
	if !got["https://"+url1] || !got["https://"+url2] {
		t.Errorf("LAN-маяки не донесли оба URL: %v", got)
	}
}

// TestE2E_QRGatingAndTunnelOrigin (Hearth v1, этап 6): сквозная проверка
// QR-гейта и Origin туннеля. /qr.png на админском листенере до готовности
// туннеля отдаёт 503, после — 200 и PNG; смена адреса туннеля меняет
// контент QR; WS-подключение с Origin текущего туннеля принимается хабом.
// Фейковый cloudflared, сеть не используется.
func TestE2E_QRGatingAndTunnelOrigin(t *testing.T) {
	dir := t.TempDir()
	st, err := store.New(filepath.Join(dir, "hearth.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ps := pairing.New(st)
	reg := adapter.NewRegistry()

	var mu sync.Mutex
	var publicHandler http.Handler
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hh := publicHandler
		mu.Unlock()
		if hh == nil {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		hh.ServeHTTP(w, r)
	}))
	defer hs.Close()
	publicAddr := strings.TrimPrefix(hs.URL, "http://")
	h := hub.New(hub.HubConfig{Pair: ps, Registry: reg, Store: st, PublicAddr: publicAddr})
	cfg := &config.Config{
		ListenAddr: "127.0.0.1:0",
		DataDir:    dir,
		Tunnel: config.TunnelConfig{
			Enabled: true, BinPath: "fake-cloudflared", LocalPort: 8787, BeaconPort: 51822,
		},
	}
	srv := web.New(h, ps, reg, st, cfg)
	mu.Lock()
	publicHandler = srv.PublicHandler()
	mu.Unlock()
	adminHS := httptest.NewServer(srv.AdminHandler())
	defer adminHS.Close()

	url1 := "qr-one.trycloudflare.com"
	url2 := "qr-two.trycloudflare.com"
	logs := &logCapture{}
	launcher := &manualLauncher{urls: make(chan string)}
	// Хук доводит URL до хаба: checkOrigin должен знать адрес туннеля.
	statusFn, stopFn := startTunnelWithHook(cfg, logs.printf, func(u string) {
		h.BroadcastTunnelURL(u)
	}, append(testTunnelOpts(), tunnel.WithLauncher(launcher))...)
	defer stopFn()
	srv.SetTunnelStatus(statusFn)

	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 5 * time.Second

	// 1. WS-клиент по loopback-Origin публичного порта: сопряжение и
	// аутентификация дают токен для статус-API. Код потребляется
	// сопряжением — для QR будет отдельный код (шаг 2).
	codeWS, _, err := ps.NewCode(store.RoleOwner, "phone")
	if err != nil {
		t.Fatal(err)
	}
	hdr := http.Header{}
	hdr.Set("Origin", "http://"+publicAddr)
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(hs.URL, "http")+"/ws", hdr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	wsSend(t, conn, map[string]any{"type": "pair", "code": codeWS, "device_name": "phone"})
	m := wsRead(t, conn)
	if m["type"] != "pair.ok" {
		t.Fatalf("want pair.ok, got %v", m)
	}
	token := wsStr(t, m, "token")

	// 2. Отдельный код для QR: /qr.png сверяется с активным кодом из
	// holder сервера (SeedCode), а не со стором парования.
	codeQR, qrExp, err := ps.NewCode(store.RoleOwner, "qr-view")
	if err != nil {
		t.Fatal(err)
	}
	srv.SeedCode(codeQR, qrExp)

	// 3. До готовности туннеля /qr.png — 503 (гейт этапа 6).
	resp, err := http.Get(adminHS.URL + "/qr.png?code=" + codeQR)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("QR до готовности туннеля: status = %d, want 503", resp.StatusCode)
	}

	// 4. Первый адрес: статус-API online; QR доступен, это PNG.
	launcher.urls <- url1
	waitAPIURL(t, adminHS, token, "https://"+url1)
	resp, err = http.Get(adminHS.URL + "/qr.png?code=" + codeQR)
	if err != nil {
		t.Fatal(err)
	}
	qr1, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("QR после готовности туннеля: status = %d, want 200", resp.StatusCode)
	}
	if !bytes.HasPrefix(qr1, []byte("\x89PNG\r\n\x1a\n")) {
		t.Fatalf("QR не PNG: %q", qr1)
	}

	// 5. Смена адреса: контент QR меняется.
	launcher.urls <- url2
	waitAPIURL(t, adminHS, token, "https://"+url2)
	resp, err = http.Get(adminHS.URL + "/qr.png?code=" + codeQR)
	if err != nil {
		t.Fatal(err)
	}
	qr2, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("QR после смены адреса: status = %d, want 200", resp.StatusCode)
	}
	if bytes.Equal(qr1, qr2) {
		t.Error("контент QR не изменился после смены адреса туннеля")
	}

	// 6. WS-подключение с Origin текущего туннеля принимается хабом
	// (checkOrigin, этап 2). Повторные попытки — адрес туннеля доходит
	// до хаба асинхронно.
	code2, _, err := ps.NewCode(store.RoleOwner, "tablet")
	if err != nil {
		t.Fatal(err)
	}
	thdr := http.Header{}
	thdr.Set("Origin", "https://"+url2)
	var tconn *websocket.Conn
	deadline := time.Now().Add(10 * time.Second)
	for {
		tconn, _, err = dialer.Dial("ws"+strings.TrimPrefix(hs.URL, "http")+"/ws", thdr)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("WS с Origin туннеля не принят: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer tconn.Close()
	wsSend(t, tconn, map[string]any{"type": "pair", "code": code2, "device_name": "tablet"})
	if m := wsRead(t, tconn); m["type"] != "pair.ok" {
		t.Fatalf("want pair.ok с Origin туннеля, got %v", m)
	}
}
