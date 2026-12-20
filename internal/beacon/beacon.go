// Package beacon рассылает в локальную сеть (LAN) UDP-маятки с публичным
// URL демона hearth. Клиенты на той же сети находят адрес туннеля без
// единого реестра: демон periodically повторяет текущий URL, а при его
// смене рассылает маяк немедленно.
//
// Формат маятка: «HEARTH1 <url>» (один пробел-разделитель, без перевода
// строки). Используется только стандартный пакет net — внешних
// зависимостей нет (правило фазы 3).
package beacon

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"
)

const (
	// PayloadPrefix — маркер протокола LAN-маяков hearth.
	PayloadPrefix = "HEARTH1 "

	// DefaultPort — фиксированный UDP-порт назначения маяков.
	DefaultPort = 51821

	// DefaultInterval — как часто повторяется рассылка текущего URL.
	DefaultInterval = 30 * time.Second

	// DefaultHost — адрес широковещательной рассылки (limited broadcast).
	DefaultHost = "255.255.255.255"
)

// Beacon отправляет UDP-маяки «HEARTH1 <url>»: немедленно при смене URL
// (Announce) и периодически (Start), чтобы клиенты в той же сети узнали
// публичный адрес демона. Потокобезопасен.
type Beacon struct {
	port     int
	host     string
	interval time.Duration

	mu     sync.Mutex
	url    string
	conn   *net.UDPConn
	closed bool
}

// Option настраивает Beacon (функциональные опции; нулевые значения
// игнорируются — остаётся дефолт).
type Option func(*Beacon)

// WithPort задаёт UDP-порт назначения (по умолчанию DefaultPort).
func WithPort(port int) Option {
	return func(b *Beacon) {
		if port > 0 && port <= 65535 {
			b.port = port
		}
	}
}

// WithHost задаёт хост назначения (по умолчанию DefaultHost — broadcast).
// В тестах подставляется 127.0.0.1.
func WithHost(host string) Option {
	return func(b *Beacon) {
		if host != "" {
			b.host = host
		}
	}
}

// WithInterval задаёт период повторной рассылки (по умолчанию DefaultInterval).
func WithInterval(d time.Duration) Option {
	return func(b *Beacon) {
		if d > 0 {
			b.interval = d
		}
	}
}

// New создаёт Beacon с учётом опций.
func New(opts ...Option) *Beacon {
	b := &Beacon{
		port:     DefaultPort,
		host:     DefaultHost,
		interval: DefaultInterval,
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// Announce фиксирует текущий URL и рассылает маяк немедленно (смена URL).
func (b *Beacon) Announce(url string) {
	b.mu.Lock()
	b.url = url
	b.mu.Unlock()
	b.send(url)
}

// Start запускает периодическую повторную рассылку текущего URL с
// заданным интервалом до отмены ctx. Блокируется — запускать в горутине.
// Пока URL ещё не задан, тики ничего не рассылают.
func (b *Beacon) Start(ctx context.Context) {
	t := time.NewTicker(b.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			b.mu.Lock()
			url := b.url
			b.mu.Unlock()
			if url != "" {
				b.send(url)
			}
		}
	}
}

// Close закрывает сокет и запрещает последующие рассылки. Идемпотентен.
func (b *Beacon) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	if b.conn != nil {
		_ = b.conn.Close()
		b.conn = nil
	}
}

// send пишет один маяк «HEARTH1 <url>» в назначением адрес. Сокет
// создаётся лениво и переиспользуется; при закрытом Beacon — no-op.
func (b *Beacon) send(url string) {
	if url == "" {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	if b.conn == nil {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
		if err != nil {
			b.mu.Unlock()
			return
		}
		// Разрешаем широковещательную рассылку (для DefaultHost это
		// обязательно; для unicast в тестах безвредно). У net.UDPConn
		// нет метода SetBroadcast — ставим SO_BROADCAST напрямую.
		setSocketBroadcast(conn)
		b.conn = conn
	}
	conn := b.conn
	b.mu.Unlock()

	dst, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", b.host, b.port))
	if err != nil {
		return
	}
	_, _ = conn.WriteToUDP([]byte(PayloadPrefix+url), dst)
}
