package tunnel

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// Тесты переподдержания туннеля между рестартами демона (фаза 3, задача 3):
// после рестарта демон читает tunnel.json и, если «осиротевший» cloudflared
// ещё жив, переподключается к нему, сохраняя тот же trycloudflare-URL.
// Сеть и настоящий cloudflared не используются.

// bombLauncher — Launcher, падение теста при любом вызове Launch.
// В сценариях переподдержания новый туннель запускать нельзя.
type bombLauncher struct{ t *testing.T }

func (b bombLauncher) Launch(context.Context, string, func(string)) (Process, error) {
	b.t.Errorf("Launch вызван: туннель должен переподключаться, а не запускаться заново")
	return nil, errors.New("bomb launcher called")
}

// writeStateFile пишет состояние в файл напрямую (в обход Manager).
func writeStateFile(t *testing.T, path string, st TunnelState) {
	t.Helper()
	if err := saveState(path, st); err != nil {
		t.Fatalf("write state: %v", err)
	}
}

// readStateFile читает состояние файла через загрузчик пакета.
func readStateFile(t *testing.T, path string) *TunnelState {
	t.Helper()
	st, err := loadState(path)
	if err != nil {
		t.Fatalf("load state: %v", err)
	}
	return st
}

// TestManager_Reattach_LiveOrphan: демон упал и поднялся заново; cloudflared
// жив. Менеджер обязан принять его: тот же URL, новый Launch не требуется,
// а Stop не убивает процесс, который не является cloudflared.
func TestManager_Reattach_LiveOrphan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	writeStateFile(t, path, TunnelState{
		PID:       os.Getpid(), // «осиротевший» cloudflared = сам тест-процесс
		URL:       testURL,
		StartedAt: time.Now().UTC(),
	})

	m := New(8080,
		WithLauncher(bombLauncher{t}),
		WithStateFile(path),
		WithProcessAlive(func(pid int) bool { return pid == os.Getpid() }),
		WithProcessName(func(int) string { return "not-cloudflared.exe" }),
	)

	var gotURLs []string
	m.OnURLChange(func(u string) { gotURLs = append(gotURLs, u) })

	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if st := m.Status(); st != StatusOnline {
		t.Errorf("status после переподключения = %q, want online", st)
	}
	if got := m.URL(); got != testURL {
		t.Errorf("url после переподключения = %q, want %q", got, testURL)
	}
	if len(gotURLs) != 1 || gotURLs[0] != testURL {
		t.Errorf("OnURLChange вызван %v, want ровно [%s]", gotURLs, testURL)
	}
	// Переподключение не должно стирать состояние: туннель ещё жив.
	if st := readStateFile(t, path); st == nil || st.PID != os.Getpid() || st.URL != testURL {
		t.Errorf("state file после переподключения = %+v, want pid=%d url=%s", st, os.Getpid(), testURL)
	}

	if err := m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// Stop не должен убивать процесс с чужим именем (защита от переиспользования PID).
	if st := readStateFile(t, path); st != nil {
		t.Errorf("state file не удалён при Stop: %+v", st)
	}
	if st := m.Status(); st != StatusStopped {
		t.Errorf("status после Stop = %q, want stopped", st)
	}
}

// TestManager_Reattach_DeadOrphan: записанный pid мёртв — менеджер запускает
// новый туннель и перезаписывает состояние свежим URL и pid.
func TestManager_Reattach_DeadOrphan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	writeStateFile(t, path, TunnelState{
		PID:       999999, // pid, которого в системе нет
		URL:       testURL,
		StartedAt: time.Now().UTC(),
	})

	l := &fakeLauncher{defaultBehavior: fakeBehavior{lines: []string{testURLLine}}}
	m := New(8080,
		WithLauncher(l),
		WithStateFile(path),
		WithProcessAlive(func(int) bool { return false }),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return m.Status() == StatusOnline && m.URL() == testURL && l.count() == 1
	})
	st := readStateFile(t, path)
	if st == nil {
		t.Fatal("state file не записан после свежего запуска")
	}
	if st.PID != fakeProcPID || st.URL != testURL {
		t.Errorf("state = %+v, want pid=%d url=%s", st, fakeProcPID, testURL)
	}
	if st.StartedAt.IsZero() {
		t.Error("state started_at нулевой")
	}
	_ = m.Stop()
}

// TestManager_Reattach_InvalidURL: в файле URL не trycloudflare-домена —
// переподдерживаться не на что, менеджер обязан запустить новый туннель.
func TestManager_Reattach_InvalidURL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	writeStateFile(t, path, TunnelState{
		PID:       os.Getpid(),
		URL:       "https://evil.example.com/path",
		StartedAt: time.Now().UTC(),
	})

	l := &fakeLauncher{defaultBehavior: fakeBehavior{lines: []string{testURLLine}}}
	m := New(8080,
		WithLauncher(l),
		WithStateFile(path),
		WithProcessAlive(func(int) bool { return true }),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return m.Status() == StatusOnline && m.URL() == testURL && l.count() == 1
	})
	st := readStateFile(t, path)
	if st == nil || st.URL != testURL {
		t.Errorf("state = %+v, want свежий URL %s", st, testURL)
	}
	_ = m.Stop()
}

// TestManager_Reattach_CorruptStateFile: битый файл состояния не должен
// мешать запуску; после первого URL файл становится валидным.
func TestManager_Reattach_CorruptStateFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tunnel.json")
	if err := os.WriteFile(path, []byte("{битый json"), 0o600); err != nil {
		t.Fatal(err)
	}

	l := &fakeLauncher{defaultBehavior: fakeBehavior{lines: []string{testURLLine}}}
	m := New(8080,
		WithLauncher(l),
		WithStateFile(path),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return m.Status() == StatusOnline && l.count() == 1
	})
	st := readStateFile(t, path)
	if st == nil || st.URL != testURL {
		t.Errorf("state = %+v, want свежий URL %s", st, testURL)
	}
	_ = m.Stop()
}

// TestManager_Reattach_NoStateFile: файла состояния нет — обычный запуск,
// после первого URL файл появляется.
func TestManager_Reattach_NoStateFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")

	l := &fakeLauncher{defaultBehavior: fakeBehavior{lines: []string{testURLLine}}}
	m := New(8080,
		WithLauncher(l),
		WithStateFile(path),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return m.Status() == StatusOnline && l.count() == 1
	})
	st := readStateFile(t, path)
	if st == nil || st.PID != fakeProcPID || st.URL != testURL {
		t.Errorf("state = %+v, want pid=%d url=%s", st, fakeProcPID, testURL)
	}
	_ = m.Stop()
}

// TestManager_Reattach_WatcherRestartsOnDeath: переподключённый «осиротевший»
// cloudflared умирает — Watcher обязан заметить это и запустить новый туннель
// с новым URL, перезаписав состояние.
func TestManager_Reattach_WatcherRestartsOnDeath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	writeStateFile(t, path, TunnelState{
		PID:       1234,
		URL:       testURL,
		StartedAt: time.Now().UTC(),
	})

	var checks atomic.Int32
	l := &fakeLauncher{defaultBehavior: fakeBehavior{lines: []string{secondURLLine}}}
	m := New(8080,
		WithLauncher(l),
		WithStateFile(path),
		WithProcessAlive(func(int) bool { return checks.Add(1) <= 3 }), // три «живых» проверки, затем мёртв
		WithReattachInterval(10*time.Millisecond),
		WithBackoff(time.Millisecond, 2*time.Millisecond),
		WithJitter(zeroJitter),
		WithSleep(instantSleep),
	)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// После смерти «осиротевшего» процесса должен начаться новый туннель.
	waitFor(t, 5*time.Second, func() bool {
		return l.count() == 1 && m.URL() == secondURL && m.Status() == StatusOnline
	})
	st := readStateFile(t, path)
	if st == nil || st.PID != fakeProcPID || st.URL != secondURL {
		t.Errorf("state = %+v, want pid=%d url=%s", st, fakeProcPID, secondURL)
	}

	if err := m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// Новый процесс должен быть убит супервизором при Stop.
	if p := l.proc(0); p.kills() != 1 {
		t.Errorf("killCount = %d, want 1", p.kills())
	}
	if st := readStateFile(t, path); st != nil {
		t.Errorf("state file не удалён при Stop: %+v", st)
	}
}
