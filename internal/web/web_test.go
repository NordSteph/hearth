package web

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	qrcode "github.com/skip2/go-qrcode"
	_ "modernc.org/sqlite"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/mock"
	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/hub"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
)

// testEnv bundles a web.Server under test with its dependencies and live
// HTTP endpoints: публичный листенер (srv — уходит в туннель: /healthz,
// /ws, /app/*) и админский (adminSrv — в бою привязан к 127.0.0.1:
// админка, мастер, код, QR; Hearth v1, этап 2, ТЗ «Безопасность»).
type testEnv struct {
	srv      *httptest.Server
	adminSrv *httptest.Server
	web      *Server
	store    *store.Store
	dbPath   string
	pair     *pairing.Service
	owner    pairing.Device
	token    string
	// publicAddr — host:port публичного тестового сервера; для Origin-
	// проверки WS (Hearth v1, этап 2).
	publicAddr string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "hearth-test.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	ps := pairing.New(st)
	reg := adapter.NewRegistry()
	reg.Register(mock.New())

	// Отложенный handler: порт httptest известен только после запуска,
	// а хабу нужен PublicAddr для Origin-проверки (Hearth v1, этап 2).
	var mu sync.Mutex
	var publicHandler http.Handler
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		h := publicHandler
		mu.Unlock()
		if h == nil {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	publicAddr := strings.TrimPrefix(srv.URL, "http://")
	h := hub.New(hub.HubConfig{Pair: ps, Registry: reg, Store: st, PublicAddr: publicAddr})
	cfg := &config.Config{ListenAddr: "127.0.0.1:8787", DataDir: t.TempDir()}
	w := New(h, ps, reg, st, cfg)
	mu.Lock()
	publicHandler = w.PublicHandler()
	mu.Unlock()
	adminSrv := httptest.NewServer(w.AdminHandler())
	t.Cleanup(adminSrv.Close)
	env := &testEnv{srv: srv, adminSrv: adminSrv, web: w, store: st, dbPath: dbPath, pair: ps, publicAddr: publicAddr}
	env.owner, env.token = pairOwner(t, env)
	return env
}

// pairOwner pairs a fresh owner device via the pairing service and returns
// its device and plaintext token.
func pairOwner(t *testing.T, env *testEnv) (pairing.Device, string) {
	t.Helper()
	code, _, err := env.pair.NewCode(store.RoleOwner, "owner")
	if err != nil {
		t.Fatalf("NewCode: %v", err)
	}
	token, dev, err := env.pair.Pair(code, "owner")
	if err != nil {
		t.Fatalf("Pair: %v", err)
	}
	return dev, token
}

// pairDevice pairs a fresh device-role device and returns its token and id.
func pairDevice(t *testing.T, env *testEnv) (string, pairing.Device) {
	t.Helper()
	code, _, err := env.pair.NewCode(store.RoleDevice, "phone")
	if err != nil {
		t.Fatalf("NewCode: %v", err)
	}
	token, dev, err := env.pair.Pair(code, "phone")
	if err != nil {
		t.Fatalf("Pair: %v", err)
	}
	return token, dev
}

// get выполняет чистый HTTP GET к админскому листенеру (в бою привязан к
// 127.0.0.1: админка, мастер, код, QR — Hearth v1, этап 2, ТЗ
// «Безопасность») и читает тело.
func get(t *testing.T, env *testEnv, path string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(env.adminSrv.URL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, string(body)
}

// getPublic выполняет чистый HTTP GET к публичному листенеру (уходит в
// туннель: healthz и PWA) и читает тело.
func getPublic(t *testing.T, env *testEnv, path string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(env.srv.URL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, string(body)
}

// postJSON POSTs v as JSON to path with an optional Bearer token — к
// админскому листенеру.
func postJSON(t *testing.T, env *testEnv, path string, v any, token string) *http.Response {
	t.Helper()
	var r io.Reader
	if v != nil {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		r = strings.NewReader(string(b))
	}
	req, err := http.NewRequest(http.MethodPost, env.adminSrv.URL+path, r)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	return resp
}

func qrPNG(content string) ([]byte, error) {
	return qrcode.Encode(content, qrcode.Medium, 256)
}

func TestHealthz(t *testing.T) {
	env := newTestEnv(t)
	resp, body := getPublic(t, env, "/healthz")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("body is not JSON: %v (%q)", err, body)
	}
	if ok, _ := m["ok"].(bool); !ok {
		t.Errorf("ok = %v, want true", m["ok"])
	}
}

func TestServerPage(t *testing.T) {
	env := newTestEnv(t)
	resp, body := get(t, env, "/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Errorf("Content-Type = %q, want text/html", ct)
	}
	for _, want := range []string{"Hearth", "Mock Agent"} {
		if !strings.Contains(body, want) {
			t.Errorf("page does not contain %q", want)
		}
	}
	// Single static binary, autonomy: no external CDN/script resources.
	for _, bad := range []string{"cdn.", "unpkg.com", "cdnjs.cloudflare"} {
		if strings.Contains(body, bad) {
			t.Errorf("page references an external resource %q", bad)
		}
	}
	// Fresh holder: no active pair code yet.
	if !strings.Contains(body, "Нет активного кода") {
		t.Errorf("page should state that there is no active pair code")
	}
}

// TestServerPage_PWALinkAndTunnel — фаза 4, задача 5: серверная страница
// содержит ссылку на PWA-интерфейс и адрес туннеля (когда провайдер
// зарегистрирован и туннель вышел в online). Терминология — «сопряжение».
func TestServerPage_PWALinkAndTunnel(t *testing.T) {
	env := newTestEnv(t)
	env.web.SetTunnelStatus(func() TunnelStatus {
		return TunnelStatus{Status: "online", URL: "https://abc-xyz.trycloudflare.com"}
	})
	resp, body := get(t, env, "/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	for _, want := range []string{`href="/app/"`, "https://abc-xyz.trycloudflare.com"} {
		if !strings.Contains(body, want) {
			t.Errorf("page does not contain %q", want)
		}
	}
	if strings.Contains(body, "парования") {
		t.Errorf("page uses the term \"парования\"; want \"сопряжения\"")
	}
	if !strings.Contains(body, "сопряжения") {
		t.Errorf("page does not contain \"сопряжения\"")
	}
}

// TestServerPage_QRGating — Hearth v1, этап 6: пока туннель не готов,
// QR на серверной странице скрыт (показана подсказка); когда туннель
// вышел в online — QR показан, подсказка скрыта.
func TestServerPage_QRGating(t *testing.T) {
	env := newTestEnv(t)
	resp := postJSON(t, env, "/api/pair-code/new", nil, env.token)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new code: status = %d, want 200", resp.StatusCode)
	}
	var out struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	resp.Body.Close()
	if out.Code == "" {
		t.Fatal("empty code")
	}
	// Туннеля нет: QR-блок скрыт, подсказка видима.
	_, body := get(t, env, "/")
	if !strings.Contains(body, `data-code="`+out.Code+`" hidden>`) {
		t.Errorf("page: qr-block not hidden without tunnel")
	}
	if !strings.Contains(body, `id="qr-waiting">`) {
		t.Errorf("page: qr-waiting hint not visible without tunnel")
	}
	// Туннель online: QR-блок показан, подсказка скрыта.
	env.web.SetTunnelStatus(func() TunnelStatus {
		return TunnelStatus{Status: "online", URL: "https://abc-xyz.trycloudflare.com"}
	})
	_, body = get(t, env, "/")
	if !strings.Contains(body, `data-code="`+out.Code+`">`) {
		t.Errorf("page: qr-block not shown with tunnel")
	}
	if !strings.Contains(body, `id="qr-waiting" hidden>`) {
		t.Errorf("page: qr-waiting hint not hidden with tunnel")
	}
}

func TestQR(t *testing.T) {
	env := newTestEnv(t)
	// Without an active code the endpoint must refuse (holder is empty).
	resp, _ := get(t, env, "/qr.png?code=no-such-code")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown code: status = %d, want 400", resp.StatusCode)
	}
	// Generate a code through the owner API.
	resp = postJSON(t, env, "/api/pair-code/new", nil, env.token)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new code: status = %d, want 200", resp.StatusCode)
	}
	var out struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	resp.Body.Close()
	if out.Code == "" {
		t.Fatal("empty code")
	}
	qrPath := "/qr.png?code=" + url.QueryEscape(out.Code)
	// Hearth v1, этап 6: пока туннель не готов, QR не показывается —
	// endpoint отказывает 503, даже если код активен.
	resp, _ = get(t, env, qrPath)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("tunnel not ready: status = %d, want 503", resp.StatusCode)
	}
	// Туннель вышел в online: QR строится из внешнего https-адреса.
	env.web.SetTunnelStatus(func() TunnelStatus {
		return TunnelStatus{Status: "online", URL: "https://abc-xyz.trycloudflare.com"}
	})
	resp, body := get(t, env, qrPath)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "image/png" {
		t.Errorf("Content-Type = %q, want image/png", ct)
	}
	if len(body) < 8 || body[0] != 0x89 || body[1] != 'P' || body[2] != 'N' || body[3] != 'G' {
		t.Errorf("body is not a PNG (first bytes %x)", []byte(body[:min(len(body), 8)]))
	}
	// Контент QR (этап 6): https://<адрес>/app#code=*** — кодируем
	// заново и сравниваем PNG байт-в-байт.
	wantContent := "https://abc-xyz.trycloudflare.com/app#code=" + out.Code
	want, err := qrPNG(wantContent)
	if err != nil {
		t.Fatalf("qrPNG: %v", err)
	}
	if body != string(want) {
		t.Errorf("QR PNG does not match %s", wantContent)
	}
	// Чужой код не принимается — проверка кода идёт раньше гейта туннеля.
	resp, _ = get(t, env, "/qr.png?code=stale-code")
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("stale code: status = %d, want 400", resp.StatusCode)
	}
}

func TestWSMounted(t *testing.T) {
	env := newTestEnv(t)
	wsURL := "ws" + strings.TrimPrefix(env.srv.URL, "http") + "/ws"
	// Hearth v1, этап 2: Origin обязателен — собственный loopback-адрес.
	hdr := http.Header{}
	hdr.Set("Origin", "http://"+env.publicAddr)
	c, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial /ws: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	// Garbage before auth must be rejected with auth.err (frozen protocol).
	if err := c.WriteMessage(websocket.TextMessage, []byte("not json")); err != nil {
		t.Fatalf("write: %v", err)
	}
	var m map[string]any
	if err := c.ReadJSON(&m); err != nil {
		t.Fatalf("read: %v", err)
	}
	if m["type"] != "auth.err" {
		t.Errorf("type = %v, want auth.err", m["type"])
	}
}

func TestAPINewCode(t *testing.T) {
	env := newTestEnv(t)
	// No token -> 401.
	resp := postJSON(t, env, "/api/pair-code/new", nil, "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: status = %d, want 401", resp.StatusCode)
	}
	resp.Body.Close()
	// Device token -> 403 (owner only).
	devToken, _ := pairDevice(t, env)
	resp = postJSON(t, env, "/api/pair-code/new", nil, devToken)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("device token: status = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	// Owner token -> code returned and stored (hash only).
	resp = postJSON(t, env, "/api/pair-code/new", nil, env.token)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("owner: status = %d, want 200", resp.StatusCode)
	}
	var out struct {
		Code      string `json:"code"`
		Purpose   string `json:"purpose"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	resp.Body.Close()
	if len(out.Code) != 8 {
		t.Errorf("code = %q, want 8 chars", out.Code)
	}
	if out.Purpose != store.RoleDevice {
		t.Errorf("purpose = %q, want %q", out.Purpose, store.RoleDevice)
	}
	if out.ExpiresAt == "" {
		t.Error("expires_at is empty")
	}
	// The plaintext code must NOT be persisted anywhere in the DB; only its
	// SHA-256 hash may appear in pair_codes. Verify via a second connection:
	// every stored code_hash must be a 64-char hex digest, and the hash of
	// the freshly issued code must be among them.
	db, err := sql.Open("sqlite", env.dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT code_hash FROM pair_codes`)
	if err != nil {
		t.Fatalf("query pair_codes: %v", err)
	}
	defer rows.Close()
	sum := sha256.Sum256([]byte(out.Code))
	wantHash := hex.EncodeToString(sum[:])
	found := false
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			t.Fatalf("scan code_hash: %v", err)
		}
		if len(h) != 64 {
			t.Errorf("pair_codes.code_hash is not a 64-char SHA-256 hex: %q", h)
		}
		if h == wantHash {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	if !found {
		t.Error("SHA-256 of the new pair code is not stored in pair_codes")
	}
	// The page must now show the active code.
	_, body := get(t, env, "/")
	if !strings.Contains(body, out.Code) {
		t.Errorf("page does not show the active pair code")
	}
}

func TestAPIRevoke(t *testing.T) {
	env := newTestEnv(t)
	devToken, dev := pairDevice(t, env)
	// Device token -> 403.
	resp := postJSON(t, env, "/api/devices/revoke", map[string]any{"device_id": dev.ID}, devToken)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("device token: status = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	// Owner revokes the device -> 200 ok.
	resp = postJSON(t, env, "/api/devices/revoke", map[string]any{"device_id": dev.ID}, env.token)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("owner: status = %d, want 200", resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	resp.Body.Close()
	if out["ok"] != true {
		t.Errorf("ok = %v, want true", out["ok"])
	}
	// Revoked token can no longer authenticate.
	if _, err := env.pair.Authenticate(devToken); err != pairing.ErrTokenRevoked {
		t.Errorf("Authenticate = %v, want ErrTokenRevoked", err)
	}
	// Re-revoke (device already revoked) -> 404 with a clear message.
	resp = postJSON(t, env, "/api/devices/revoke", map[string]any{"device_id": dev.ID}, env.token)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("re-revoke: status = %d, want 404", resp.StatusCode)
	}
	var errOut map[string]string
	json.NewDecoder(resp.Body).Decode(&errOut)
	resp.Body.Close()
	if errOut["error"] == "" {
		t.Error("re-revoke error message is empty")
	}
	// Revoking the owner itself -> 403 (owner protected).
	resp = postJSON(t, env, "/api/devices/revoke", map[string]any{"device_id": env.owner.ID}, env.token)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("revoke owner: status = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	// Unknown device -> 404.
	resp = postJSON(t, env, "/api/devices/revoke", map[string]any{"device_id": "nope"}, env.token)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown device: status = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
	// Missing body -> 400.
	resp = postJSON(t, env, "/api/devices/revoke", nil, env.token)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("no body: status = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestAPIServerState(t *testing.T) {
	env := newTestEnv(t)
	// Without a token -> 401.
	resp, err := http.Get(env.adminSrv.URL + "/api/server/state")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: status = %d, want 401", resp.StatusCode)
	}
	// Device token -> 403 (owner only).
	devToken, _ := pairDevice(t, env)
	req, _ := http.NewRequest(http.MethodGet, env.adminSrv.URL+"/api/server/state", nil)
	req.Header.Set("Authorization", "Bearer "+devToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("device token: status = %d, want 403", resp.StatusCode)
	}
	// Owner token -> agents and devices.
	req, _ = http.NewRequest(http.MethodGet, env.adminSrv.URL+"/api/server/state", nil)
	req.Header.Set("Authorization", "Bearer "+env.token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	var out struct {
		Agents []struct {
			ID     string `json:"id"`
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"agents"`
		Devices []struct {
			ID      string `json:"id"`
			Name    string `json:"name"`
			Role    string `json:"role"`
			Revoked bool   `json:"revoked"`
		} `json:"devices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	resp.Body.Close()
	if len(out.Agents) != 1 || out.Agents[0].ID != "mock" || out.Agents[0].Name != "Mock Agent" || out.Agents[0].Status != "online" {
		t.Errorf("agents = %+v, want [mock/Mock Agent/online]", out.Agents)
	}
	if len(out.Devices) != 2 {
		t.Errorf("devices = %+v, want owner + device", out.Devices)
	} else {
		var sawOwner bool
		for _, d := range out.Devices {
			if d.ID == env.owner.ID && d.Role == store.RoleOwner {
				sawOwner = true
			}
		}
		if !sawOwner {
			t.Errorf("owner device missing from %+v", out.Devices)
		}
	}
}

func TestAPIMethodAndRouteGuards(t *testing.T) {
	env := newTestEnv(t)
	// POST on /healthz -> 405.
	resp, err := http.Post(env.srv.URL+"/healthz", "application/json", nil)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /healthz: status = %d, want 405", resp.StatusCode)
	}
	// GET on /api/pair-code/new -> 405.
	resp, _ = get(t, env, "/api/pair-code/new")
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/pair-code/new: status = %d, want 405", resp.StatusCode)
	}
	// Unknown /api route -> 404.
	resp, _ = get(t, env, "/api/nope")
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET /api/nope: status = %d, want 404", resp.StatusCode)
	}
	// Unknown non-api route -> 404.
	resp, _ = get(t, env, "/nope")
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET /nope: status = %d, want 404", resp.StatusCode)
	}
}

func TestHolderNotPersistedAcrossRestart(t *testing.T) {
	// The holder lives only in memory: after a "restart" (new Server over
	// the same store) the QR endpoint must again refuse the old code.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hearth.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer st.Close()
	ps := pairing.New(st)
	reg := adapter.NewRegistry()
	reg.Register(mock.New())
	cfg := &config.Config{ListenAddr: "127.0.0.1:8787", DataDir: dir}
	code, _, err := ps.NewCode(store.RoleOwner, "owner")
	if err != nil {
		t.Fatalf("NewCode: %v", err)
	}
	// Simulate a restart: fresh Server instance over the same store. The
	// code was never registered in any holder here, and even if it had been
	// in the previous instance, the new one must not know it.
	w2 := New(hub.New(hub.HubConfig{Pair: ps, Registry: reg, Store: st}), ps, reg, st, cfg)
	srv2 := httptest.NewServer(w2.AdminHandler())
	defer srv2.Close()
	qrPath := "/qr.png?code=" + code
	resp, err := http.Get(srv2.URL + qrPath)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("after restart: /qr.png status = %d, want 400 (holder must be empty)", resp.StatusCode)
	}
}

// --- PWA-раздача (фаза 4, задача 2) ----------------------------------------

// TestPWAAssets проверяет, что демон раздаёт оболочку PWA на /app/*:
// каждый ресурс — 200, верный Content-Type, непустое тело.
func TestPWAAssets(t *testing.T) {
	env := newTestEnv(t)
	cases := []struct {
		path  string
		ctype string
	}{
		{"/app/", "text/html"},
		{"/app", "text/html"},
		{"/app/index.html", "text/html"},
		{"/app/app.js", "text/javascript"},
		{"/app/style.css", "text/css"},
		{"/app/manifest.webmanifest", "application/manifest+json"},
		{"/app/sw.js", "text/javascript"},
		{"/app/icon-192.png", "image/png"},
		{"/app/icon-512.png", "image/png"},
	}
	for _, cs := range cases {
		resp, err := http.Get(env.srv.URL + cs.path)
		if err != nil {
			t.Fatalf("GET %s: %v", cs.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: status = %d, want 200", cs.path, resp.StatusCode)
			continue
		}
		ct := resp.Header.Get("Content-Type")
		if !strings.HasPrefix(ct, cs.ctype) {
			t.Errorf("GET %s: Content-Type = %q, want prefix %q", cs.path, ct, cs.ctype)
		}
		if len(body) == 0 {
			t.Errorf("GET %s: empty body", cs.path)
		}
	}
	// Неизвестный путь внутри /app — 404, а не чужой файл.
	resp, err := http.Get(env.srv.URL + "/app/nope.txt")
	if err != nil {
		t.Fatalf("GET /app/nope.txt: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET /app/nope.txt: status = %d, want 404", resp.StatusCode)
	}
}

// TestPWASwNoCache — скрипт service worker должен отдаваться со свежим
// заголовком Cache-Control: no-cache.
func TestPWASwNoCache(t *testing.T) {
	env := newTestEnv(t)
	resp, err := http.Get(env.srv.URL + "/app/sw.js")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	cc := resp.Header.Get("Cache-Control")
	if !strings.Contains(cc, "no-cache") {
		t.Errorf("sw.js Cache-Control = %q, want no-cache", cc)
	}
}

// TestPWAManifest — манифест: валидный JSON, name, start_url=/app/,
// display=standalone, иконки 192 и 512.
func TestPWAManifest(t *testing.T) {
	env := newTestEnv(t)
	resp, err := http.Get(env.srv.URL + "/app/manifest.webmanifest")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var m struct {
		Name      string `json:"name"`
		ShortName string `json:"short_name"`
		StartURL  string `json:"start_url"`
		Display   string `json:"display"`
		Icons     []struct {
			Src   string `json:"src"`
			Sizes string `json:"sizes"`
			Type  string `json:"type"`
		} `json:"icons"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatalf("manifest decode: %v", err)
	}
	if m.Name != "Hearth" {
		t.Errorf("name = %q, want Hearth", m.Name)
	}
	if m.StartURL != "/app/" {
		t.Errorf("start_url = %q, want /app/", m.StartURL)
	}
	if m.Display != "standalone" {
		t.Errorf("display = %q, want standalone", m.Display)
	}
	found := map[string]bool{}
	for _, ic := range m.Icons {
		if ic.Type != "image/png" {
			t.Errorf("icon %s: type = %q, want image/png", ic.Src, ic.Type)
		}
		found[ic.Sizes] = true
	}
	for _, want := range []string{"192x192", "512x512"} {
		if !found[want] {
			t.Errorf("manifest icons missing size %s (found %v)", want, found)
		}
	}
}

// TestPWAServiceWorker — sw.js перечисляет shell-ресурсы в кэше.
func TestPWAServiceWorker(t *testing.T) {
	env := newTestEnv(t)
	resp, err := http.Get(env.srv.URL + "/app/sw.js")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, res := range []string{
		"/app/", "/app/app.js", "/app/style.css",
		"/app/manifest.webmanifest", "/app/icon-192.png", "/app/icon-512.png",
	} {
		if !strings.Contains(string(body), res) {
			t.Errorf("sw.js missing shell resource %s", res)
		}
	}
}

// TestPWAIndexNoTokens — статическая index.html не содержит токенов и
// секретов (они живут только в localStorage клиента и в БД сервера).
func TestPWAIndexNoTokens(t *testing.T) {
	env := newTestEnv(t)
	resp, err := http.Get(env.srv.URL + "/app/")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	s := string(body)
	for _, bad := range []string{"Bearer", "hearth_token", "token"} {
		if strings.Contains(s, bad) {
			t.Errorf("index.html contains %q — tokens must not appear in HTML", bad)
		}
	}
}
