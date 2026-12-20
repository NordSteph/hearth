package beacon

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

// listenUDP открывает loopback UDP-слушатель на свободном порту.
// Тесты фазы 3 не должны трогать реальные сети — только loopback.
func listenUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("resolve udp addr: %v", err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// readPayload читает одну datagram с дедлайном и возвращает её текст.
func readPayload(t *testing.T, lc *net.UDPConn) string {
	t.Helper()
	lc.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1024)
	n, _, err := lc.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("read udp: %v", err)
	}
	return string(buf[:n])
}

// TestBeacon_Announce: при смене URL (Announce) слушатель на loopback
// получает ровно один beacon вида «HEARTH1 <url>».
func TestBeacon_Announce(t *testing.T) {
	lc := listenUDP(t)
	port := lc.LocalAddr().(*net.UDPAddr).Port

	b := New(WithPort(port), WithHost("127.0.0.1"))
	defer b.Close()

	b.Announce("https://abc-xyz.trycloudflare.com")

	got := readPayload(t, lc)
	want := PayloadPrefix + "https://abc-xyz.trycloudflare.com"
	if got != want {
		t.Fatalf("payload = %q, want %q", got, want)
	}
}

// TestBeacon_Periodic: периодический режим (Start) повторяет рассылку
// текущего URL с заданным интервалом — слушатель принимает >= 2 beacon.
func TestBeacon_Periodic(t *testing.T) {
	lc := listenUDP(t)
	port := lc.LocalAddr().(*net.UDPAddr).Port

	b := New(WithPort(port), WithHost("127.0.0.1"), WithInterval(40*time.Millisecond))
	defer b.Close() // отложен позже cancel — сработает после отмены ctx

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // сработает первым: гасит горутину до закрытия сокета
	go b.Start(ctx)

	// Задаём URL, чтобы периодическим тикам было что рассылать.
	b.Announce("https://periodic.trycloudflare.com")

	// Минимум два beacon: немедленный (Announce) + как минимум один периодический.
	for i := 0; i < 2; i++ {
		got := readPayload(t, lc)
		if !strings.HasPrefix(got, PayloadPrefix) {
			t.Fatalf("beacon #%d = %q, want prefix %q", i, got, PayloadPrefix)
		}
	}
}

// TestBeacon_PayloadFormat: полезная нагрузка — ровно «HEARTH1 <url>»,
// одна пробела-разделитель, без завершающего перевода строки.
func TestBeacon_PayloadFormat(t *testing.T) {
	lc := listenUDP(t)
	port := lc.LocalAddr().(*net.UDPAddr).Port

	b := New(WithPort(port), WithHost("127.0.0.1"))
	defer b.Close()

	b.Announce("https://x-y.trycloudflare.com")

	got := readPayload(t, lc)
	want := PayloadPrefix + "https://x-y.trycloudflare.com"
	if got != want {
		t.Fatalf("payload = %q, want %q", got, want)
	}
	if strings.Contains(got, "\n") || strings.Contains(got, "\r") {
		t.Fatalf("payload must not contain line breaks: %q", got)
	}
}

// TestBeacon_Defaults:-New без опций использует порт 51821 и broadcast-host.
func TestBeacon_Defaults(t *testing.T) {
	b := New()
	defer b.Close()
	if b.port != DefaultPort {
		t.Fatalf("default port = %d, want %d", b.port, DefaultPort)
	}
	if b.host != DefaultHost {
		t.Fatalf("default host = %q, want %q", b.host, DefaultHost)
	}
	if b.interval != DefaultInterval {
		t.Fatalf("default interval = %s, want %s", b.interval, DefaultInterval)
	}
}
