// Package tunnel manages the lifecycle of a supervised cloudflared quick
// tunnel (trycloudflare), giving the daemon public access without a VPN.
//
// The Manager runs `cloudflared tunnel --url http://127.0.0.1:<port>`,
// intercepts the generated https://*.trycloudflare.com URL from stderr,
// supervises the process with exponential-backoff restarts, and exposes
// the current state via Status()/URL()/OnURLChange().
//
// Process launching is abstracted behind the Launcher interface so tests
// can inject a fake; the default implementation uses os/exec. The real
// cloudflared binary is never started by the test suite.
//
// Shutdown contract: Stop() cancels the supervision context; the
// supervision goroutine is the single place that kills the current
// process and collects it via Wait(), so no zombie is ever left and
// Kill() is invoked exactly once per process.
package tunnel

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Status describes the tunnel state.
type Status int

// Tunnel states.
const (
	// StatusStopped — the manager is not running.
	StatusStopped Status = iota
	// StatusStarting — supervision started, no URL yet.
	StatusStarting
	// StatusOnline — a trycloudflare URL is active.
	StatusOnline
	// StatusError — no URL arrived within the timeout, or a launch error.
	StatusError
)

func (s Status) String() string {
	switch s {
	case StatusStopped:
		return "stopped"
	case StatusStarting:
		return "starting"
	case StatusOnline:
		return "online"
	case StatusError:
		return "error"
	default:
		return fmt.Sprintf("status(%d)", int(s))
	}
}

// urlPattern matches trycloudflare quick-tunnel URLs inside stderr lines
// (they appear inside an ASCII box, e.g. "|  https://foo.trycloudflare.com  |").
var urlPattern = regexp.MustCompile(`https://[a-z0-9][a-z0-9-]*\.trycloudflare\.com`)

// ErrRunning is returned by Start when supervision is already active.
var ErrRunning = errors.New("tunnel: already running")

// Launcher starts the tunnel process pointing at targetURL. It returns a
// Process whose Wait blocks until the process exits; onURL receives every
// stderr line captured by the launcher.
type Launcher interface {
	Launch(ctx context.Context, targetURL string, onURL func(line string)) (Process, error)
}

// Process is a running tunnel process.
type Process interface {
	// PID returns the OS pid of the process (0 if unknown). It is used to
	// persist tunnel state so a later daemon run can reattach to an
	// orphaned cloudflared instead of starting a new tunnel.
	PID() int
	Wait() error
	Kill() error
}

// ExecLauncher is the default Launcher: it runs the real cloudflared
// binary via os/exec and captures its stderr line by line. The process is
// killed automatically when ctx is cancelled (exec.CommandContext).
type ExecLauncher struct {
	// Bin is the cloudflared executable path or name. Defaults to "cloudflared".
	Bin string
	// Protocol optionally forces the cloudflared connector protocol (for
	// example "http2"). Empty leaves cloudflared's default (auto). On
	// networks that break sustained QUIC/UDP streams, "http2" (TCP) keeps
	// the connector connected instead of flapping.
	Protocol string
}

// tunnelArgs builds the cloudflared quick-tunnel command-line arguments. A
// non-empty protocol is passed explicitly via --protocol; an empty one leaves
// cloudflared's default protocol selection in place.
func tunnelArgs(targetURL, protocol string) []string {
	args := []string{"tunnel", "--url", targetURL}
	if protocol != "" {
		args = append(args, "--protocol", protocol)
	}
	return args
}

func (l ExecLauncher) Launch(ctx context.Context, targetURL string, onURL func(string)) (Process, error) {
	bin := l.Bin
	if bin == "" {
		bin = "cloudflared"
	}
	cmd := exec.CommandContext(ctx, bin, tunnelArgs(targetURL, l.Protocol)...)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("tunnel: stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("tunnel: start %s: %w", bin, err)
	}
	p := &execProcess{cmd: cmd}
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			onURL(sc.Text())
		}
	}()
	return p, nil
}

type execProcess struct {
	cmd *exec.Cmd

	mu     sync.Mutex
	killed bool
}

func (p *execProcess) Wait() error { return p.cmd.Wait() }

// PID returns the OS pid of the process, or 0 if it never started.
func (p *execProcess) PID() int {
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *execProcess) Kill() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.killed {
		return nil
	}
	p.killed = true
	if p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Kill()
}

// Option customises a Manager.
type Option func(*manager)

// WithLauncher replaces the process launcher (tests inject a fake).
func WithLauncher(l Launcher) Option { return func(m *manager) { m.launcher = l } }

// WithURLTimeout sets how long to wait for the first URL before marking
// the tunnel as errored. Defaults to 30s.
func WithURLTimeout(d time.Duration) Option { return func(m *manager) { m.urlTimeout = d } }

// WithBackoff sets the restart backoff base and ceiling.
// Defaults: base 1s, ceiling 30s.
func WithBackoff(base, ceiling time.Duration) Option {
	return func(m *manager) { m.backoffBase = base; m.backoffCeil = ceiling }
}

// WithSleep replaces the backoff sleep (tests use an instant one).
func WithSleep(fn func(ctx context.Context, d time.Duration) error) Option {
	return func(m *manager) { m.sleep = fn }
}

// WithJitter replaces the backoff jitter (tests use a deterministic one).
func WithJitter(fn func(d time.Duration) time.Duration) Option {
	return func(m *manager) { m.jitter = fn }
}

// WithStateFile enables persistence of the tunnel URL and process pid so a
// restarted daemon can reattach to an orphaned cloudflared and keep the
// same trycloudflare URL (фаза 3, задача 3). Empty — persistence disabled.
func WithStateFile(path string) Option { return func(m *manager) { m.stateFile = path } }

// WithProcessAlive replaces the "is this pid alive" probe (tests inject a fake).
func WithProcessAlive(fn func(pid int) bool) Option {
	return func(m *manager) { m.processAlive = fn }
}

// WithProcessName replaces the process-name lookup (tests inject a fake).
func WithProcessName(fn func(pid int) string) Option {
	return func(m *manager) { m.processName = fn }
}

// WithReattachInterval sets how often a reattached orphan process is
// re-checked for liveness. Defaults to 30s.
func WithReattachInterval(d time.Duration) Option {
	return func(m *manager) { m.reattachInterval = d }
}

// Manager supervises a cloudflared quick tunnel process.
type Manager struct {
	m *manager
}

type manager struct {
	launcher    Launcher
	targetURL   string
	urlTimeout  time.Duration
	backoffBase time.Duration
	backoffCeil time.Duration
	sleep       func(ctx context.Context, d time.Duration) error
	jitter      func(d time.Duration) time.Duration

	// Переподдержание после рестарта (фаза 3, задача 3).
	stateFile        string
	processAlive     func(pid int) bool
	processName      func(pid int) string
	processKill      func(pid int) error
	reattachInterval time.Duration

	mu      sync.Mutex
	status  Status
	url     string
	lastErr error
	cbs     []func(url string)
	procID  int64
	cancel  context.CancelFunc
	supDone chan struct{}
	running bool
	stopReq bool

	// Состояние текущего процесса (под mu):
	reattached bool   // процесс унаследован от предыдущего запуска демона
	curPID     int    // OS pid текущего процесса (0 — неизвестен)
	pendingURL string // URL, пойманный до того, как стал известен curPID
}

// New creates a Manager. port is the local HTTP port the tunnel exposes.
func New(port int, opts ...Option) *Manager {
	m := &manager{
		launcher:    ExecLauncher{},
		targetURL:   fmt.Sprintf("http://127.0.0.1:%d", port),
		urlTimeout:  30 * time.Second,
		backoffBase: time.Second,
		backoffCeil: 30 * time.Second,
		sleep: func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		},
		jitter: func(d time.Duration) time.Duration {
			return time.Duration(rand.Int63n(int64(d)/2 + 1))
		},
		processAlive:     DefaultProcessAlive,
		processName:      DefaultProcessName,
		processKill:      DefaultProcessKill,
		reattachInterval: 30 * time.Second,
	}
	for _, opt := range opts {
		opt(m)
	}
	return &Manager{m: m}
}

// Status returns the current tunnel status.
func (mg *Manager) Status() Status {
	mg.m.mu.Lock()
	defer mg.m.mu.Unlock()
	return mg.m.status
}

// URL returns the current trycloudflare URL, empty if none yet.
func (mg *Manager) URL() string {
	mg.m.mu.Lock()
	defer mg.m.mu.Unlock()
	return mg.m.url
}

// Err returns the last error that moved the tunnel to StatusError.
func (mg *Manager) Err() error {
	mg.m.mu.Lock()
	defer mg.m.mu.Unlock()
	return mg.m.lastErr
}

// OnURLChange registers a callback invoked whenever the tunnel URL changes
// (first URL, or a new URL after a restart). Multiple callbacks are
// supported; they run sequentially on the goroutine that detected the URL.
func (mg *Manager) OnURLChange(cb func(url string)) {
	mg.m.mu.Lock()
	defer mg.m.mu.Unlock()
	mg.m.cbs = append(mg.m.cbs, cb)
}

// Start launches the first process synchronously (so a launch error is
// returned immediately) and runs the supervision loop in a goroutine.
// The provided context cancels supervision. Start returns ErrRunning if
// supervision is already active.
//
// Before launching, Start tries to reattach to an orphaned cloudflared
// recorded in the state file (previous daemon run): if that process is
// still alive and its URL is valid, the tunnel is adopted as-is and the
// same trycloudflare URL is kept.
func (mg *Manager) Start(ctx context.Context) error {
	m := mg.m
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return ErrRunning
	}
	m.running = true
	m.status = StatusStarting
	m.url = ""
	m.lastErr = nil
	m.stopReq = false
	m.reattached = false
	m.curPID = 0
	m.pendingURL = ""
	sctx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.supDone = make(chan struct{})
	m.mu.Unlock()

	if m.tryReattach(sctx) {
		return nil
	}
	if err := m.launchSupervise(sctx); err != nil {
		cancel()
		return err
	}
	return nil
}

// launchSupervise starts a fresh tunnel process and hands it to the
// supervision loop. The per-launch id guards against stale stderr lines.
func (m *manager) launchSupervise(sctx context.Context) error {
	m.mu.Lock()
	m.procID++
	id := m.procID
	m.mu.Unlock()

	proc, err := m.launcher.Launch(sctx, m.targetURL, func(line string) { m.handleLine(line, id) })
	if err != nil {
		m.mu.Lock()
		m.lastErr = err
		m.status = StatusError
		m.running = false
		m.mu.Unlock()
		return err
	}

	m.mu.Lock()
	m.curPID = proc.PID()
	if m.pendingURL != "" && m.stateFile != "" {
		_ = saveState(m.stateFile, TunnelState{PID: m.curPID, URL: m.pendingURL, StartedAt: time.Now().UTC()})
		m.pendingURL = ""
	}
	m.mu.Unlock()

	go m.supervise(sctx, proc, id)
	return nil
}

// tryReattach adopts an orphaned cloudflared from a previous daemon run:
// the state file must hold a valid trycloudflare URL and the recorded pid
// must still be alive. Returns true when the tunnel is now online with the
// saved URL; a stale or corrupt state file is deleted either way.
func (m *manager) tryReattach(sctx context.Context) bool {
	if m.stateFile == "" {
		return false
	}
	st, err := loadState(m.stateFile)
	if err != nil || st == nil {
		return false // битый или пустой файл — запускаемся заново
	}
	if !urlPattern.MatchString(st.URL) || st.PID <= 0 || !m.processAlive(st.PID) {
		_ = deleteState(m.stateFile)
		return false
	}
	m.mu.Lock()
	m.url = st.URL
	m.status = StatusOnline
	m.lastErr = nil
	m.reattached = true
	m.curPID = st.PID
	cbs := append([]func(string){}, m.cbs...)
	m.mu.Unlock()

	for _, cb := range cbs {
		cb(st.URL)
	}
	go m.watchOrphan(sctx, st.PID)
	return true
}

// watchOrphan monitors a reattached orphan process. If it dies, the state
// file is dropped and a fresh tunnel is launched under supervision (the
// new process's supervise goroutine then owns supDone). When the daemon
// stops (ctx cancelled), the watcher closes supDone so Stop can return.
func (m *manager) watchOrphan(sctx context.Context, pid int) {
	ticker := time.NewTicker(m.reattachInterval)
	defer ticker.Stop()
	for {
		select {
		case <-sctx.Done():
			close(m.supDone)
			return
		case <-ticker.C:
			if m.processAlive(pid) {
				continue
			}
			// «Осиротевший» процесс умер: чистим состояние и запускаем свежий
			// туннель — тот же контракт, что и при рестарте демона.
			_ = deleteState(m.stateFile)
			m.mu.Lock()
			m.reattached = false
			m.curPID = 0
			if !m.stopReq {
				m.url = ""
				m.status = StatusStarting
			}
			stop := m.stopReq
			m.mu.Unlock()
			if stop {
				close(m.supDone)
				return
			}
			if err := m.launchSupervise(sctx); err != nil {
				close(m.supDone) // супервизор не запущен — закрываем сами
			}
			return
		}
	}
}

// isCloudflaredName reports whether name is the cloudflared executable
// (case-insensitive, with or without .exe).
func isCloudflaredName(name string) bool {
	n := strings.ToLower(filepath.Base(name))
	return n == "cloudflared" || n == "cloudflared.exe"
}

// Stop cancels supervision, which kills the current process and waits for
// it to finish; Stop then blocks until the supervision goroutine has fully
// exited, so no zombie is left. Idempotent and safe in any state.
func (mg *Manager) Stop() error {
	m := mg.m
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return nil
	}
	m.stopReq = true
	reattached := m.reattached
	pid := m.curPID
	stateFile := m.stateFile
	cancel := m.cancel
	done := m.supDone
	m.mu.Unlock()

	// Унаследованный «осиротевший» cloudflared убиваем только если он всё
	// ещё cloudflared: pid мог быть переиспользован другим процессом.
	// Свой процесс убивает супервизор — здесь его не трогаем.
	if reattached && pid > 0 && isCloudflaredName(m.processName(pid)) {
		_ = m.processKill(pid)
	}
	if stateFile != "" {
		_ = deleteState(stateFile)
	}

	if cancel != nil {
		cancel()
	}
	<-done
	m.mu.Lock()
	m.running = false
	m.status = StatusStopped
	m.mu.Unlock()
	return nil
}

// supervise owns the current process: it kills it on shutdown and waits
// for it via Wait(). It restarts the process with exponential backoff;
// the restart counter resets after a successful URL.
func (m *manager) supervise(ctx context.Context, first Process, firstID int64) {
	defer func() {
		// If supervision ends without an explicit Stop (parent context
		// cancelled, or a restart launch failed), release the manager so
		// it is not stuck "running" forever.
		m.mu.Lock()
		if m.running && !m.stopReq {
			m.running = false
			if m.status != StatusError {
				m.status = StatusStopped
			}
		}
		m.mu.Unlock()
		close(m.supDone)
	}()

	restarts := int64(0)
	proc := first
	for {
		waitErrCh := make(chan error, 1)
		p := proc // capture a copy: `proc` is reassigned on restart
		go func() { waitErrCh <- p.Wait() }()

		var timer *time.Timer
		var timeoutC <-chan time.Time
		if m.urlTimeout > 0 {
			timer = time.NewTimer(m.urlTimeout)
			timeoutC = timer.C
		}

		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			_ = proc.Kill()
			<-waitErrCh
			return
		case <-timeoutC:
			if timer != nil {
				timer.Stop()
			}
			// No URL within the timeout: mark error but keep the process
			// alive — cloudflared may print the URL late, and a late URL
			// still moves the status to online (handleLine).
			m.mu.Lock()
			if m.url == "" && !m.stopReq {
				m.lastErr = fmt.Errorf("tunnel: no URL within %s", m.urlTimeout)
				m.status = StatusError
			}
			m.mu.Unlock()
			select {
			case <-waitErrCh:
			case <-ctx.Done():
				_ = proc.Kill()
				<-waitErrCh
				return
			}
		case <-waitErrCh:
			// process exited on its own
		}

		// Process gone (or shutdown requested): drop the stale URL.
		m.mu.Lock()
		stopped := m.stopReq || ctx.Err() != nil
		hadURL := m.url != ""
		if !stopped {
			m.url = ""
			m.status = StatusStarting
			m.curPID = 0
		}
		m.mu.Unlock()
		if stopped {
			return
		}

		// Backoff before restart; the counter resets after a successful URL.
		if hadURL {
			restarts = 0
		}
		delay := m.backoffBase << uint(restarts)
		if delay <= 0 || delay > m.backoffCeil {
			delay = m.backoffCeil
		}
		delay += m.jitter(delay)
		if err := m.sleep(ctx, delay); err != nil {
			return
		}
		if !hadURL {
			restarts++
		}

		m.mu.Lock()
		if m.stopReq {
			m.mu.Unlock()
			return
		}
		m.procID++
		launchID := m.procID // fresh per launch: closure captures this copy
		m.mu.Unlock()

		newProc, err := m.launcher.Launch(ctx, m.targetURL, func(line string) { m.handleLine(line, launchID) })
		if err != nil {
			m.mu.Lock()
			m.lastErr = err
			m.status = StatusError
			m.mu.Unlock()
			return
		}
		m.mu.Lock()
		m.curPID = newProc.PID()
		if m.pendingURL != "" && m.stateFile != "" {
			_ = saveState(m.stateFile, TunnelState{PID: m.curPID, URL: m.pendingURL, StartedAt: time.Now().UTC()})
			m.pendingURL = ""
		}
		m.mu.Unlock()
		proc = newProc
	}
}

// handleLine intercepts trycloudflare URLs from stderr lines. Lines from
// stale processes (id mismatch) or after a stop request are ignored.
func (m *manager) handleLine(line string, id int64) {
	match := urlPattern.FindString(line)
	if match == "" {
		return
	}
	m.mu.Lock()
	if id != m.procID || m.stopReq {
		m.mu.Unlock()
		return
	}
	changed := m.url != match
	m.url = match
	m.status = StatusOnline
	m.lastErr = nil
	cbs := append([]func(string){}, m.cbs...)
	// Сохраняем состояние для переподдержания после рестарта. Если URL
	// пришёл синхронно внутри Launch, curPID ещё не известен — откладываем.
	if m.stateFile != "" {
		if m.curPID > 0 {
			m.pendingURL = ""
			_ = saveState(m.stateFile, TunnelState{PID: m.curPID, URL: match, StartedAt: time.Now().UTC()})
		} else {
			m.pendingURL = match
		}
	}
	m.mu.Unlock()

	if changed {
		for _, cb := range cbs {
			cb(match)
		}
	}
}

// compile-time interface checks
var (
	_ Launcher = ExecLauncher{}
	_ Process  = (*execProcess)(nil)
)
