package hub

import (
	"net/http"
	"testing"

	"github.com/gorilla/websocket"
)

// originHeader собирает заголовки рукопожатия с Origin (пустой — без
// заголовка: не-браузерный клиент).
func originHeader(origin string) http.Header {
	h := http.Header{}
	if origin != "" {
		h.Set("Origin", origin)
	}
	return h
}

// TestOrigin_RejectsForeignOrigin: ТЗ «Безопасность» (Hearth v1, этап 2):
// WS принимает только соединения со своего адреса. Чужой Origin
// (злоумышленный сайт, использующий браузер жертвы), loopback с чужим
// портом и отсутствие Origin-заголовка — отклоняются (403).
func TestOrigin_RejectsForeignOrigin(t *testing.T) {
	env := newTestEnv(t)
	for _, origin := range []string{
		"https://evil.example.com",
		"http://127.0.0.1:1",
		"http://localhost:9999",
		"",
	} {
		c, resp, err := websocket.DefaultDialer.Dial(env.wsURL, originHeader(origin))
		if err == nil {
			c.Close()
			t.Errorf("origin %q: соединение должно быть отклонено", origin)
			continue
		}
		if resp != nil && resp.StatusCode != http.StatusForbidden {
			t.Errorf("origin %q: статус = %d, want 403", origin, resp.StatusCode)
		}
	}
}

// TestOrigin_AllowsLoopbackPublicPort: собственный loopback-адрес демона
// (порт публичного листенера) разрешён — и 127.0.0.1, и localhost.
func TestOrigin_AllowsLoopbackPublicPort(t *testing.T) {
	env := newTestEnv(t)
	for _, host := range []string{"127.0.0.1", "localhost"} {
		c, _, err := websocket.DefaultDialer.Dial(env.wsURL, originHeader("http://"+host+":"+env.publicAddrPort()))
		if err != nil {
			t.Errorf("origin http://%s:%s: %v", host, env.publicAddrPort(), err)
			continue
		}
		c.Close()
	}
}

// TestOrigin_AllowsCurrentTunnelOrigin: текущий адрес trycloudflare
// разрешён; после смены URL старый адрес перестаёт входить в список.
func TestOrigin_AllowsCurrentTunnelOrigin(t *testing.T) {
	env := newTestEnv(t)
	env.hub.BroadcastTunnelURL("https://abc-xyz.trycloudflare.com")

	c, _, err := websocket.DefaultDialer.Dial(env.wsURL, originHeader("https://abc-xyz.trycloudflare.com"))
	if err != nil {
		t.Fatalf("origin туннеля отклонён: %v", err)
	}
	c.Close()

	// Адрес сменился: старый больше не разрешён, новый разрешён.
	env.hub.BroadcastTunnelURL("https://def-uvw.trycloudflare.com")
	if c2, _, err := websocket.DefaultDialer.Dial(env.wsURL, originHeader("https://abc-xyz.trycloudflare.com")); err == nil {
		c2.Close()
		t.Error("устаревший origin туннеля должен отклоняться после смены URL")
	}
	c3, _, err := websocket.DefaultDialer.Dial(env.wsURL, originHeader("https://def-uvw.trycloudflare.com"))
	if err != nil {
		t.Fatalf("новый origin туннеля отклонён: %v", err)
	}
	c3.Close()
}
