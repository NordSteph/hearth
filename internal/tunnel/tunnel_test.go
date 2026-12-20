// Пакет internal/tunnel — менеджер жизненного цикла cloudflared quick tunnel.
// Тесты используют фейковый Launcher: без реальной сети и без реального cloudflared.
package tunnel

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testURL       = "https://some-random-words.trycloudflare.com"
	testURLLine   = "2025-01-01T00:00:00Z INF |  " + testURL + "  |"
	secondURL     = "https://other-random-words.trycloudflare.com"
	secondURLLine = "2025-01-01T00:00:00Z INF |  " + secondURL + "  |"
	noiseLine     = "2025-01-01T00:00:00Z INF Registered tunnel connection connIndex=0"

	// fakeProcPID — pid, который фейковый процесс сообщает через PID().
	fakeProcPID = 4242
)

// errFakeKilled — причину выхода фейкового процесса после Kill().
var errFakeKilled = errors.New("fake process killed")

// fakeProc имитирует запущенный процесс: тест сам решает, когда придут
// строки stderr и когда процесс завершится.
type fakeProc struct {
	onLine func(string)
	pid    int // pid, сообщаемый через PID()

	once    sync.Once
	mu      sync.Mutex
	exited  bool
	exitErr error

	killCount int32
	exitCh    chan struct{}
	doneCh    chan struct{} // закрывается после возврата Wait()
}

func newFakeProc(onLine func(string)) *fakeProc {
	return &fakeProc{onLine: onLine, pid: fakeProcPID, exitCh: make(chan struct{}), doneCh: make(chan struct{})}
}

// PID возвращает pid фейкового процесса (для сохранения состояния и
// переподдержания после рестарта демона).
func (p *fakeProc) PID() int { return p.pid }

// Emit передаёт строку stderr менеджеру.
func (p *fakeProc) Emit(line string) { p.onLine(line) }

// Exit завершает процесс с указанной ошибкой (идемпотентна).
func (p *fakeProc) Exit(err error) {
	p.mu.Lock()
	if p.exited {
		p.mu.Unlock()
		return
	}
	p.exited = true
	p.exitErr = err
	p.mu.Unlock()
	close(p.exitCh)
}

// Kill имитирует убийство процесса.
func (p *fakeProc) Kill() error {
	atomic.AddInt32(&p.killCount, 1)
	p.Exit(errFakeKilled)
	return nil
}

func (p *fakeProc) Wait() error {
	<-p.exitCh
	p.mu.Lock()
	err := p.exitErr
	p.mu.Unlock()
	close(p.doneCh)
	return err
}

func (p *fakeProc) kills() int { return int(atomic.LoadInt32(&p.killCount)) }
func (p *fakeProc) waited() bool {
	select {
	case <-p.doneCh:
		return true
	default:
		return false
	}
}

// fakeBehavior описывает поведение одного запуска фейкового Launcher.
type fakeBehavior struct {
	lines   []string // строки stderr, выводимые сразу при запуске
	exitErr error    // не nil — процесс сразу завершается с этой ошибкой; иначе висит до Kill/Exit
}

// fakeLauncher — внедряемый Launcher для тестов.
type fakeLauncher struct {
	mu              sync.Mutex
	procs           []*fakeProc
	behaviors       []fakeBehavior // поведения по индексам запусков
	defaultBehavior fakeBehavior   // поведение, когда запусков больше, чем behaviors
	launchErr       error          // если задан — все запуски падают с этой ошибкой
}

func (l *fakeLauncher) Launch(_ context.Context, _ string, onLine func(string)) (Process, error) {
	l.mu.Lock()
	if l.launchErr != nil {
		err := l.launchErr
		l.mu.Unlock()
		return nil, err
	}
	idx := len(l.procs)
	b := l.defaultBehavior
	if idx < len(l.behaviors) {
		b = l.behaviors[idx]
	}
	p := newFakeProc(onLine)
	l.procs = append(l.procs, p)
	l.mu.Unlock()

	for _, line := range b.lines {
		onLine(line)
	}
	if b.exitErr != nil {
		p.Exit(b.exitErr)
	}
	return p, nil
}

func (l *fakeLauncher) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.procs)
}

func (l *fakeLauncher) proc(i int) *fakeProc {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.procs[i]
}

// zeroJitter — детерминированный джиттер для точных проверок экспоненты.
func zeroJitter(time.Duration) time.Duration { return 0 }

// instantSleep — sleep, который не ждёт, но уважает отмену контекста.
func instantSleep(ctx context.Context, _ time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// waitFor опрашивает условие до дедлайна.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

// newTestManager — менеджер с фейковым Launcher и ускоренными таймерами.
func newTestManager(l Launcher, urlTimeout time.Duration) *Manager {
	return New(8080,
		WithLauncher(l),
		WithURLTimeout(urlTimeout),
		WithBackoff(time.Second, 30*time.Second),
		WithSleep(instantSleep),
		WithJitter(zeroJitter),
	)
}

// TestURLInterception — table-driven перехват URL из строк stderr.
func TestURLInterception(t *testing.T) {
	cases := []struct {
		name string
		line string
		want string
	}{
		{"ascii box line", testURLLine, testURL},
		{"bare line", "visit https://abc-123.trycloudflare.com now", "https://abc-123.trycloudflare.com"},
		{"connection noise", noiseLine, ""},
		{"uppercase not matched", "HTTPS://ABC-1.trycloudflare.com", ""},
		{"dash-first not matched", "https://-bad.trycloudflare.com", ""},
		{"subdomain not matched", "https://x.y.trycloudflare.com", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fl := &fakeLauncher{}
			m := newTestManager(fl, 5*time.Second)
			if err := m.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			fl.proc(0).Emit(tc.line)
			if tc.want == "" {
				time.Sleep(100 * time.Millisecond)
				if got := m.URL(); got != "" {
					t.Errorf("URL() = %q, want empty", got)
				}
				if got := m.Status(); got == StatusOnline {
					t.Errorf("Status() = %v, want not online", got)
				}
			} else {
				waitFor(t, 2*time.Second, func() bool { return m.URL() == tc.want })
				if got := m.Status(); got != StatusOnline {
					t.Errorf("Status() = %v, want online", got)
				}
			}
			_ = m.Stop()
		})
	}
}

// TestManagerDelayedURLCallbackOnce: URL появляется с задержкой →
// starting → online, URL() верен, колбэк срабатывает ровно один раз.
func TestManagerDelayedURLCallbackOnce(t *testing.T) {
	fl := &fakeLauncher{}
	m := newTestManager(fl, 30*time.Second)

	var mu sync.Mutex
	var cbs []string
	m.OnURLChange(func(u string) {
		mu.Lock()
		cbs = append(cbs, u)
		mu.Unlock()
	})

	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := m.Status(); got != StatusStarting {
		t.Errorf("Status() = %v, want starting", got)
	}
	if got := m.URL(); got != "" {
		t.Errorf("URL() = %q, want empty before URL", got)
	}

	fl.proc(0).Emit(testURLLine)
	waitFor(t, 2*time.Second, func() bool {
		return m.Status() == StatusOnline && m.URL() == testURL
	})

	// Дубликаты и шум не должны порождать повторных колбэков.
	fl.proc(0).Emit(testURLLine)
	fl.proc(0).Emit(noiseLine)
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(cbs) != 1 || cbs[0] != testURL {
		t.Errorf("callbacks = %v, want exactly [%s]", cbs, testURL)
	}
	_ = m.Stop()
}

// TestManagerRestartBackoffAndCounterReset: процесс падает до URL →
// рестарты с экспоненциальным backoff, потом URL → online, счётчик сброшен.
func TestManagerRestartBackoffAndCounterReset(t *testing.T) {
	crash := errors.New("boom")
	fl := &fakeLauncher{
		behaviors: []fakeBehavior{
			{exitErr: crash},
			{exitErr: crash},
			{exitErr: crash},
			{lines: []string{testURLLine}}, // 4-й запуск: URL и висит
		},
		defaultBehavior: fakeBehavior{}, // дальше — висит
	}

	var delaysMu sync.Mutex
	var delays []time.Duration
	recordSleep := func(ctx context.Context, d time.Duration) error {
		delaysMu.Lock()
		delays = append(delays, d)
		delaysMu.Unlock()
		return instantSleep(ctx, d)
	}

	m := New(8080,
		WithLauncher(fl),
		WithURLTimeout(30*time.Second),
		WithBackoff(time.Second, 30*time.Second),
		WithSleep(recordSleep),
		WithJitter(zeroJitter),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { return fl.count() >= 4 })
	waitFor(t, 2*time.Second, func() bool {
		return m.URL() == testURL && m.Status() == StatusOnline
	})

	// Падаем уже после URL: backoff должен начаться заново с базы.
	fl.proc(3).Exit(crash)
	waitFor(t, 2*time.Second, func() bool { return fl.count() >= 5 })

	delaysMu.Lock()
	got := append([]time.Duration(nil), delays...)
	delaysMu.Unlock()
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, time.Second}
	if len(got) != len(want) {
		t.Fatalf("backoff delays = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("delay[%d] = %v, want %v", i, got[i], want[i])
		}
	}
	if got := m.Status(); got != StatusStarting {
		t.Errorf("Status() after restart = %v, want starting", got)
	}
	_ = m.Stop()
}

// TestManagerBackoffCeiling: backoff не превышает потолок.
func TestManagerBackoffCeiling(t *testing.T) {
	crash := errors.New("boom")
	fl := &fakeLauncher{defaultBehavior: fakeBehavior{exitErr: crash}}

	var delaysMu sync.Mutex
	var delays []time.Duration
	recordSleep := func(ctx context.Context, d time.Duration) error {
		delaysMu.Lock()
		delays = append(delays, d)
		delaysMu.Unlock()
		return instantSleep(ctx, d)
	}
	m := New(8080,
		WithLauncher(fl),
		WithURLTimeout(30*time.Second),
		WithBackoff(time.Second, 4*time.Second),
		WithSleep(recordSleep),
		WithJitter(zeroJitter),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		delaysMu.Lock()
		n := len(delays)
		delaysMu.Unlock()
		return n >= 6
	})
	_ = m.Stop()

	delaysMu.Lock()
	defer delaysMu.Unlock()
	for i, d := range delays {
		if d > 4*time.Second {
			t.Errorf("delay[%d] = %v exceeds ceiling 4s", i, d)
		}
	}
	// 1, 2, 4, 4, 4, 4
	wantSeq := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second}
	for i := range wantSeq {
		if delays[i] != wantSeq[i] {
			t.Errorf("delay[%d] = %v, want %v", i, delays[i], wantSeq[i])
		}
	}
}

// TestManagerNoURLTimeout: нет URL за отведённое время → статус error,
// процесс при этом живёт (решение: cloudflared может печатать URL поздно);
// поздний URL переводит статус в online.
func TestManagerNoURLTimeout(t *testing.T) {
	fl := &fakeLauncher{} // висит без строк
	m := newTestManager(fl, 50*time.Millisecond)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { return m.Status() == StatusError })

	if n := fl.proc(0).kills(); n != 0 {
		t.Errorf("process killed %d times after URL timeout, want it kept alive", n)
	}

	fl.proc(0).Emit(testURLLine)
	waitFor(t, 2*time.Second, func() bool {
		return m.Status() == StatusOnline && m.URL() == testURL
	})
	_ = m.Stop()
}

// TestManagerURLChange: рестарт процесса с другим URL → второй колбэк.
func TestManagerURLChange(t *testing.T) {
	fl := &fakeLauncher{
		behaviors: []fakeBehavior{
			{lines: []string{testURLLine}},
			{lines: []string{secondURLLine}},
		},
	}
	m := newTestManager(fl, 30*time.Second)

	var mu sync.Mutex
	var cbs []string
	m.OnURLChange(func(u string) {
		mu.Lock()
		cbs = append(cbs, u)
		mu.Unlock()
	})

	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return m.URL() == testURL })

	fl.proc(0).Exit(errors.New("restart with new url"))
	waitFor(t, 2*time.Second, func() bool { return m.URL() == secondURL })
	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(cbs) == 2 && cbs[1] == secondURL
	})
	if got := m.Status(); got != StatusOnline {
		t.Errorf("Status() = %v, want online", got)
	}
	_ = m.Stop()
}

// TestManagerStop: Stop() убивает процесс, ждёт завершения (фейковый
// процесс считает вызовы Wait), повторный Stop() — no-op.
func TestManagerStop(t *testing.T) {
	fl := &fakeLauncher{}
	m := newTestManager(fl, 30*time.Second)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return fl.count() >= 1 })
	p := fl.proc(0)

	if err := m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if n := p.kills(); n != 1 {
		t.Errorf("Kill() calls = %d, want 1", n)
	}
	if !p.waited() {
		t.Error("Wait() did not complete after Stop (zombie left)")
	}
	if got := m.Status(); got != StatusStopped {
		t.Errorf("Status() = %v, want stopped", got)
	}

	// Повторный Stop() — идемпотентный no-op.
	if err := m.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if n := p.kills(); n != 1 {
		t.Errorf("Kill() calls after second Stop = %d, want 1", n)
	}

	// Stop() на never-started менеджере тоже no-op.
	m2 := newTestManager(&fakeLauncher{}, 30*time.Second)
	if err := m2.Stop(); err != nil {
		t.Errorf("Stop on fresh manager: %v", err)
	}
}

// TestManagerStopDuringBackoff: Stop() во время backoff-паузы корректно
// останавливает супервизию (рестарты прекращаются).
func TestManagerStopDuringBackoff(t *testing.T) {
	crash := errors.New("boom")
	fl := &fakeLauncher{
		behaviors:       []fakeBehavior{{exitErr: crash}},
		defaultBehavior: fakeBehavior{exitErr: crash}, // бесконечный краш-цикл
	}
	m := New(8080,
		WithLauncher(fl),
		WithURLTimeout(30*time.Second),
		WithBackoff(time.Second, 30*time.Second),
		WithSleep(instantSleep),
		WithJitter(zeroJitter),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return fl.count() >= 2 })

	if err := m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := m.Status(); got != StatusStopped {
		t.Errorf("Status() = %v, want stopped", got)
	}
	before := fl.count()
	time.Sleep(100 * time.Millisecond)
	if after := fl.count(); after != before {
		t.Errorf("supervision kept launching after Stop: %d -> %d", before, after)
	}
}

// TestManagerStartTwice и перезапуск после Stop.
func TestManagerStartLifecycle(t *testing.T) {
	fl := &fakeLauncher{}
	m := newTestManager(fl, 30*time.Second)

	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	err := m.Start(context.Background())
	if !errors.Is(err, ErrRunning) {
		t.Errorf("second Start error = %v, want ErrRunning", err)
	}
	if err := m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start after Stop: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return fl.count() >= 2 })
	_ = m.Stop()
}

// TestExecLauncherMissingBinary: реальный Launcher с несуществующим путём
// даёт понятную ошибку; статус — error. Реальный cloudflared не запускается.
func TestExecLauncherMissingBinary(t *testing.T) {
	const missing = "hearth-no-such-cloudflared-binary"
	m := New(8080, WithLauncher(ExecLauncher{Bin: missing}))
	err := m.Start(context.Background())
	if err == nil {
		t.Fatal("Start with missing binary: expected error, got nil")
	}
	if !strings.Contains(err.Error(), missing) {
		t.Errorf("error %q does not mention binary path %q", err.Error(), missing)
	}
	if got := m.Status(); got != StatusError {
		t.Errorf("Status() = %v, want error", got)
	}
	if m.Err() == nil {
		t.Error("Err() = nil, want last error")
	}
}

// TestStatusString — человекочитаемые имена состояний.
func TestStatusString(t *testing.T) {
	cases := map[Status]string{
		StatusStopped:  "stopped",
		StatusStarting: "starting",
		StatusOnline:   "online",
		StatusError:    "error",
	}
	for s, want := range cases {
		if got := s.String(); got != want {
			t.Errorf("Status(%d).String() = %q, want %q", int(s), got, want)
		}
	}
}
