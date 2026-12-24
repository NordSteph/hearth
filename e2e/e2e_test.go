//go:build e2e

// Package e2e contains the phase-1 end-to-end smoke test: it builds the
// real hearthd binary, runs it as a process against a temporary data
// directory on a random free port, pairs an owner device over WebSocket,
// chats with the mock agent, kills the process, restarts it with the same
// data directory and verifies that devices, history and pair codes all
// survived (controller ruling, Task 7).
package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/store"
)

// --- helpers ----------------------------------------------------------------

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

func goBin() string {
	goroot := runtime.GOROOT()
	if goroot != "" {
		cand := filepath.Join(goroot, "bin", "go")
		if runtime.GOOS == "windows" {
			cand += ".exe"
		}
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	return "go"
}

func buildDaemon(t *testing.T) string {
	t.Helper()
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "hearthd")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command(goBin(), "build", "-o", bin, "./cmd/hearthd")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build hearthd: %v\n%s", err, out)
	}
	return bin
}

type daemon struct {
	cmd      *exec.Cmd
	url      string
	adminURL string // админский листенер (127.0.0.1): страница, код, QR, мастер
	logs     *bytes.Buffer
}

func startDaemon(t *testing.T, bin, dataDir string, port, adminPort int) *daemon {
	t.Helper()

	// Pre-write config.json so ListenAddr/AdminListenAddr come from the
	// test, not the 127.0.0.1:8787/8788 defaults. С Hearth v1 этап 2
	// («Безопасность») админская страница, код сопряжения, QR и мастер
	// живут на отдельном loopback-админском листенере; публичный отдаёт
	// только /healthz, /ws и /app.
	cfg := map[string]any{
		"listen_addr":       fmt.Sprintf("127.0.0.1:%d", port),
		"admin_listen_addr": fmt.Sprintf("127.0.0.1:%d", adminPort),
		"data_dir":          dataDir,
		"adapters":          []string{"mock"},
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("encode config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "config.json"), data, 0o644); err != nil {
		t.Fatalf("write config.json: %v", err)
	}

	cmd := exec.Command(bin, "--data-dir", dataDir)
	logs := &bytes.Buffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start hearthd: %v\n%s", err, logs)
	}

	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	adminBase := fmt.Sprintf("http://127.0.0.1:%d", adminPort)
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := http.Get(base + "/healthz") //nolint:bodyclose
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				// Админский листенер поднимается вместе с публичным; ждём и
				// его, пока страница с кодом сопряжения не начнёт отдаваться.
				are, aerr := http.Get(adminBase + "/") //nolint:bodyclose
				if aerr == nil {
					_ = are.Body.Close()
					if are.StatusCode == http.StatusOK {
						t.Cleanup(func() {
							if cmd.Process != nil {
								_ = cmd.Process.Kill()
								_ = cmd.Wait()
							}
						})
						return &daemon{cmd: cmd, url: base, adminURL: adminBase, logs: logs}
					}
				}
			}
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("hearthd not healthy after 20s\n%s", logs)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (d *daemon) kill(t *testing.T) {
	t.Helper()
	if d.cmd.Process == nil {
		return
	}
	// Controller ruling (Task 7): on Windows kill via cmd.Process.Kill().
	if err := d.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill hearthd: %v", err)
	}
	_ = d.cmd.Wait()
	d.cmd.Process = nil
}

func wsDial(t *testing.T, base string, port int) *websocket.Conn {
	t.Helper()
	u := fmt.Sprintf("ws://127.0.0.1:%d/ws", port)
	// Hearth v1, этап 2: hub.checkOrigin требует заголовок Origin —
	// собственный loopback-адрес публичного порта демона.
	hdr := http.Header{}
	hdr.Set("Origin", fmt.Sprintf("http://127.0.0.1:%d", port))
	conn, _, err := websocket.DefaultDialer.Dial(u, hdr)
	if err != nil {
		t.Fatalf("dial %s: %v", u, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func sendJSON(t *testing.T, conn *websocket.Conn, v any) {
	t.Helper()
	conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := conn.WriteJSON(v); err != nil {
		t.Fatalf("write ws message: %v", err)
	}
}

func readMsg(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(20 * time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read ws message: %v (daemon logs: see test output)", err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode ws message %q: %v", data, err)
	}
	return m
}

func expectType(t *testing.T, conn *websocket.Conn, want string) map[string]any {
	t.Helper()
	for i := 0; i < 20; i++ {
		m := readMsg(t, conn)
		if m["type"] == want {
			return m
		}
		if m["type"] == "pair.err" || m["type"] == "auth.err" || m["type"] == "chat.err" {
			t.Fatalf("expected %s, got %s: %v", want, m["type"], m["error"])
		}
	}
	t.Fatalf("expected %s, never arrived", want)
	return nil
}

func postJSON(t *testing.T, base, path, token string, body any) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req, err := http.NewRequest(http.MethodPost, base+path, &buf) //nolint:noctx
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post %s: %v", path, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// --- the test ---------------------------------------------------------------

func TestE2E_PairChatRestart(t *testing.T) {
	dataDir := t.TempDir()
	port := freePort(t)
	adminPort := freePort(t)
	bin := buildDaemon(t)

	// 1. First launch: the admin page must show a bootstrap owner pair code.
	// С этапа 2 страница и код живут на админском листенере (127.0.0.1),
	// не на публичном — поэтому запрос идёт в d1.adminURL.
	d1 := startDaemon(t, bin, dataDir, port, adminPort)

	pageResp, err := http.Get(d1.adminURL + "/") //nolint:bodyclose
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	defer pageResp.Body.Close()
	if pageResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /: status %d, want 200", pageResp.StatusCode)
	}
	var page bytes.Buffer
	if _, err := page.ReadFrom(pageResp.Body); err != nil {
		t.Fatalf("read page: %v", err)
	}
	codeRe := regexp.MustCompile(`class="code">([A-Z2-9]{8})<`)
	match := codeRe.FindStringSubmatch(page.String())
	if match == nil {
		t.Fatalf("no bootstrap pair code on the page; page head: %.300s", page.String())
	}
	code := match[1]

	// 2. Pair with the bootstrap code, then auth.
	conn := wsDial(t, d1.url, port)
	sendJSON(t, conn, map[string]any{"type": "pair", "code": code, "device_name": "e2e-owner"})
	pairOK := expectType(t, conn, "pair.ok")
	token, _ := pairOK["token"].(string)
	role, _ := pairOK["role"].(string)
	if token == "" || role != "owner" {
		t.Fatalf("pair.ok: token=%q role=%q, want non-empty token and role owner", token, role)
	}

	sendJSON(t, conn, map[string]any{"type": "auth", "token": token})
	authOK := expectType(t, conn, "auth.ok")
	if r, _ := authOK["role"].(string); r != "owner" {
		t.Fatalf("auth.ok role = %q, want owner", r)
	}

	// 3. Chat with the mock agent: deltas then chat.done.
	sendJSON(t, conn, map[string]any{"type": "chat.send", "req_id": "r1", "agent": "mock", "text": "привет"})
	var (
		reply     strings.Builder
		sessionID string
	)
	for {
		m := readMsg(t, conn)
		switch m["type"] {
		case "chat.delta":
			if m["req_id"] != "r1" {
				t.Fatalf("chat.delta req_id = %v, want r1", m["req_id"])
			}
			if sid, _ := m["session_id"].(string); sid != "" {
				sessionID = sid
			}
			text, _ := m["text"].(string)
			reply.WriteString(text)
		case "chat.done":
			if sid, _ := m["session_id"].(string); sid != "" {
				sessionID = sid
			}
			goto chatDone
		case "chat.err":
			t.Fatalf("chat.err: %v", m["error"])
		}
	}
chatDone:
	if sessionID == "" {
		t.Fatal("chat.done without session_id")
	}
	if !strings.Contains(reply.String(), "привет") {
		t.Fatalf("mock reply %q does not contain the sent text", reply.String())
	}

	// 4. devices.list and sessions.list while running.
	sendJSON(t, conn, map[string]any{"type": "devices.list", "req_id": "d1"})
	dl := expectType(t, conn, "devices.list")
	devices, _ := dl["devices"].([]any)
	if len(devices) != 1 {
		t.Fatalf("devices.list: %d devices, want 1", len(devices))
	}
	dev0, _ := devices[0].(map[string]any)
	ownerDeviceID, _ := dev0["id"].(string)

	sendJSON(t, conn, map[string]any{"type": "sessions.list", "req_id": "s1", "agent": "mock"})
	sl := expectType(t, conn, "sessions.list")
	sessions, _ := sl["sessions"].([]any)
	if len(sessions) == 0 {
		t.Fatal("sessions.list: no sessions after chat")
	}

	// 5. Kill the process, restart with the SAME data dir.
	d1.kill(t)
	d2 := startDaemon(t, bin, dataDir, port, adminPort)

	// 6. Same token must still authenticate (owner).
	conn2 := wsDial(t, d2.url, port)
	sendJSON(t, conn2, map[string]any{"type": "auth", "token": token})
	expectType(t, conn2, "auth.ok")

	// 7. devices.list: the device survived.
	sendJSON(t, conn2, map[string]any{"type": "devices.list", "req_id": "d2"})
	dl2 := expectType(t, conn2, "devices.list")
	devices2, _ := dl2["devices"].([]any)
	if len(devices2) != 1 {
		t.Fatalf("after restart: %d devices, want 1", len(devices2))
	}
	dev0b, _ := devices2[0].(map[string]any)
	if id, _ := dev0b["id"].(string); id != ownerDeviceID {
		t.Fatalf("after restart: device id %q, want %q", id, ownerDeviceID)
	}

	// 8. sessions.list still answers after the restart. Note: the frozen
	// protocol routes sessions.list to the AGENT (mock keeps sessions in
	// memory), so its content is empty after a restart by design; real
	// history persistence is verified at the store level in step 10.
	sendJSON(t, conn2, map[string]any{"type": "sessions.list", "req_id": "s2", "agent": "mock"})
	expectType(t, conn2, "sessions.list")

	// 9. A new pair code can be created with the owner token. Эндпоинт кода
	// сопряжения — на админском листенере (этап 2), не на публичном.
	status, out := postJSON(t, d2.adminURL, "/api/pair-code/new", token, nil)
	if status != http.StatusOK {
		t.Fatalf("POST /api/pair-code/new: status %d, body %v", status, out)
	}
	if newCode, _ := out["code"].(string); len(newCode) != 8 {
		t.Fatalf("POST /api/pair-code/new: code = %v, want 8-char code", out["code"])
	}

	// 10. History is really on disk: stop the daemon, then read the store.
	d2.kill(t)
	st, err := store.New(filepath.Join(dataDir, "hearth.db"))
	if err != nil {
		t.Fatalf("open store after restart: %v", err)
	}
	msgs, err := st.ListMessages(sessionID, 0)
	_ = st.Close()
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	var sawUser, sawAssistant bool
	for _, m := range msgs {
		if m.Role == "user" && m.Text == "привет" {
			sawUser = true
		}
		if m.Role == "assistant" && strings.Contains(m.Text, "привет") {
			sawAssistant = true
		}
	}
	if !sawUser || !sawAssistant {
		t.Fatalf("history incomplete: user=%v assistant=%v (%d messages)", sawUser, sawAssistant, len(msgs))
	}
}
