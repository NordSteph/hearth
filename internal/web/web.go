// Package web поднимает HTTP-сервер фаза-1 демона Hearth:
// healthz, WebSocket-хаб, сервер-страницу и QR парования.
//
// Контракт безопасности (рулинг контроллера, Task 6):
//   - открытый код парования держится ТОЛЬКО в памяти этого пакета
//     (holder) и отдаётся в открытом виде лишь в момент генерации;
//     в БД никогда пишется только SHA-256-хеш (см. internal/pairing);
//   - админ-действия страницы вынесены в JSON-эндпоинты /api/* под
//     заголовком Authorization (Bearer-токен; WS-протокол Task 5 заморожен);
//   - токены устройств не логируются и не попадают в HTML.
package web

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	qrcode "github.com/skip2/go-qrcode"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/hub"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
)

//go:embed pages/server.html
var pageFS embed.FS

// Ресурсы PWA-клиента (фаза 4). Перечислены явно — тестовые файлы
// (app.test.mjs) в бинарник не попадают.
//
//go:embed app/index.html app/app.js app/style.css app/manifest.webmanifest app/sw.js app/icon-192.png app/icon-512.png
var appFS embed.FS

var pageTmpl = template.Must(template.ParseFS(pageFS, "pages/server.html"))

// heldCode — активный код парования, живущий только в памяти.
type heldCode struct {
	code      string
	expiresAt time.Time
}

// Server — HTTP-сервер демона.
type Server struct {
	hub      *hub.Hub
	pair     *pairing.Service
	registry *adapter.Registry
	store    *store.Store
	cfg      *config.Config

	mu                  sync.Mutex
	holder              *heldCode
	tunnelStatus        func() TunnelStatus
	tunnelConsentHook   func()
	autostartController func(enable bool) error
}

// TunnelStatus — состояние туннеля в статус-API (фаза 3). Status:
// "disabled" (туннель выключен — дефолт), иначе строковое представление
// tunnel.Status: "starting"/"online"/"error"/"stopped". URL — публичный
// trycloudflare-адрес (пуст до выхода туннеля в online).
type TunnelStatus struct {
	Status string `json:"status"`
	URL    string `json:"url"`
}

// SetTunnelStatus регистрирует провайдер состояния туннеля для статус-API.
// Без провайдера (или до его установки) API отдаёт "disabled" — поведение
// фаза-1/2 демона не меняется.
func (s *Server) SetTunnelStatus(fn func() TunnelStatus) {
	s.mu.Lock()
	s.tunnelStatus = fn
	s.mu.Unlock()
}

// currentTunnelStatus — потокобезопасное чтение провайдера.
func (s *Server) currentTunnelStatus() TunnelStatus {
	s.mu.Lock()
	fn := s.tunnelStatus
	s.mu.Unlock()
	if fn == nil {
		return TunnelStatus{Status: "disabled"}
	}
	return fn()
}

// New создаёт сервер. Зависимости передаются готовыми (собираются в cmd/hearthd).
func New(h *hub.Hub, ps *pairing.Service, reg *adapter.Registry, st *store.Store, cfg *config.Config) *Server {
	return &Server{hub: h, pair: ps, registry: reg, store: st, cfg: cfg}
}

// PublicHandler собирает маршруты публичного листенера — того, что уходит
// в туннель: healthz, WebSocket-хаб и PWA-клиент. Админки, мастера, кода
// сопряжения и QR здесь НЕТ (Hearth v1, этап 2, ТЗ «Безопасность»): они
// перенесены на отдельный админский листенер, привязанный к 127.0.0.1 —
// см. AdminHandler. Проверка IP-адреса тут не помогает: запросы через
// туннель тоже приходят с 127.0.0.1, поэтому разделение сделано портами.
// Метод-ограничения ServeMux дают 405 на чужой метод и 404 на неизвестный
// путь автоматически.
func (s *Server) PublicHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.Handle("/ws", s.hub.Handler())
	// PWA-клиент (фаза 4): оболочка на /app/*; /app без слэша — тоже страница.
	mux.HandleFunc("GET /app/", s.handlePWA)
	mux.HandleFunc("GET /app", s.handlePWA)
	return mux
}

// AdminHandler собирает маршруты админского листенера — он привязан к
// 127.0.0.1 и в туннель не включается (Hearth v1, этап 2, ТЗ
// «Безопасность»): админка (страница сервера), QR, код и отзыв устройств,
// API состояния и мастер первого запуска (фаза 5, §5.4: страница +
// state/consent/complete/autostart; после завершения мастер «закрыт», 410).
func (s *Server) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handlePage)
	mux.HandleFunc("GET /qr.png", s.handleQR)
	mux.HandleFunc("POST /api/pair-code/new", s.handleNewCode)
	mux.HandleFunc("POST /api/devices/revoke", s.handleRevoke)
	mux.HandleFunc("GET /api/server/state", s.handleState)
	mux.HandleFunc("GET /wizard", s.handleWizardPage)
	mux.HandleFunc("GET /api/wizard/state", s.handleWizardState)
	mux.HandleFunc("POST /api/wizard/consent", s.handleWizardConsent)
	mux.HandleFunc("POST /api/wizard/complete", s.handleWizardComplete)
	mux.HandleFunc("POST /api/wizard/autostart", s.handleWizardAutostart)
	return mux
}

// --- страницы и healthz -----------------------------------------------------

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type agentView struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
}

type deviceView struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Role    string `json:"role"`
	Revoked bool   `json:"revoked"`
	IsOwner bool   `json:"is_owner"`
}

type pageData struct {
	Agents    []agentView
	Devices   []deviceView
	Code      string
	QRURL     string
	ExpiresAt string
	TunnelURL string // публичный адрес туннеля (пуст, если туннель не запущен)
}

func (s *Server) handlePage(w http.ResponseWriter, r *http.Request) {
	d := pageData{
		Agents:  s.agentViews(r),
		Devices: s.deviceViews(),
	}
	if code, exp, ok := s.activeCode(); ok {
		d.Code = code
		d.ExpiresAt = exp.Format(time.RFC3339)
		d.QRURL = "/qr.png?code=" + url.QueryEscape(code)
	}
	d.TunnelURL = s.currentTunnelStatus().URL
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := pageTmpl.Execute(w, d); err != nil {
		s.logf("page render: %v", err)
	}
}

func (s *Server) agentViews(r *http.Request) []agentView {
	list := s.registry.List()
	out := make([]agentView, 0, len(list))
	for _, a := range list {
		st, err := a.Status(r.Context())
		if err != nil || st == "" {
			st = "offline"
		}
		out = append(out, agentView{ID: a.ID(), Name: a.Name(), Status: st})
	}
	return out
}

func (s *Server) deviceViews() []deviceView {
	devs, err := s.store.ListDevices()
	if err != nil {
		s.logf("list devices: %v", err)
		return nil
	}
	out := make([]deviceView, 0, len(devs))
	for _, d := range devs {
		out = append(out, deviceView{
			ID:      d.ID,
			Name:    d.Name,
			Role:    d.Role,
			Revoked: d.RevokedAt != nil,
			IsOwner: d.Role == store.RoleOwner,
		})
	}
	return out
}

// --- holder активного кода --------------------------------------------------

// activeCode возвращает активный код, если он есть и не истёк.
// По истечении срока holder очищается.
func (s *Server) activeCode() (code string, expires time.Time, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.holder == nil {
		return "", time.Time{}, false
	}
	if !time.Now().Before(s.holder.expiresAt) {
		s.holder = nil
		return "", time.Time{}, false
	}
	return s.holder.code, s.holder.expiresAt, true
}

// SeedCode укладывает заранее сгенерированный код парования в holder.
// Используется cmd/hearthd при первом запуске (bootstrap): на свежем
// DataDir устройств ещё нет, а POST /api/pair-code/new требует owner —
// курица и яйцо. Код живёт только в памяти этого пакета.
func (s *Server) SeedCode(code string, expiresAt time.Time) {
	s.mu.Lock()
	s.holder = &heldCode{code: code, expiresAt: expiresAt}
	s.mu.Unlock()
}

// qrHost маппит wildcard-адрес прослушивания на хост для QR и ссылки
// hearth:// (рулинг контроллера, Task 7): в локальном сценарии v1.0
// 0.0.0.0:port, :port и [::]:port показываются как 127.0.0.1:port.
func qrHost(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" || host == "[::]" {
		return net.JoinHostPort("127.0.0.1", port)
	}
	return addr
}

// HostForQR — экспортированный вариант qrHost: демон использует его, чтобы
// открыть мастер первого запуска в браузере на доступном хосте (фаза 5).
func HostForQR(addr string) string { return qrHost(addr) }

// --- QR ---------------------------------------------------------------------

// qrContent — контент QR-кода сопряжения (Hearth v1, этап 6): внешний
// https-адрес туннеля и путь PWA; код сопряжения — только во фрагменте,
// на сервер не отправляется и в серверные логи не попадает.
func qrContent(tunnelURL, code string) string {
	return strings.TrimRight(tunnelURL, "/") + "/app#code=" + code
}

func (s *Server) handleQR(w http.ResponseWriter, r *http.Request) {
	code := r.URL.Query().Get("code")
	held, _, ok := s.activeCode()
	if !ok || code == "" || code != held {
		http.Error(w, "нет активного кода сопряжения", http.StatusBadRequest)
		return
	}
	// Hearth v1, этап 6: QR строится из внешнего https-адреса туннеля,
	// а не из 127.0.0.1. Пока туннель не готов — QR не показывается.
	tunnelURL := s.currentTunnelStatus().URL
	if tunnelURL == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "туннель не готов — QR появится после запуска туннеля",
		})
		return
	}
	content := qrContent(tunnelURL, code)
	png, err := qrcode.Encode(content, qrcode.Medium, 256)
	if err != nil {
		s.logf("qr encode: %v", err)
		http.Error(w, "не удалось построить QR", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "image/png")
	_, _ = w.Write(png)
}

// --- PWA-клиент (/app/*) ----------------------------------------------------

// pwaContentTypes — соответствия расширений и Content-Type. Ресурсы,
// которых нет ни в карте, ни в appFS, отдают 404.
var pwaContentTypes = map[string]string{
	".html":        "text/html; charset=utf-8",
	".js":          "text/javascript; charset=utf-8",
	".css":         "text/css; charset=utf-8",
	".webmanifest": "application/manifest+json; charset=utf-8",
	".png":         "image/png",
}

// handlePWA раздаёт статические ресурсы PWA из embedded-файловой системы.
// /app и /app/ отдают index.html; sw.js — со свежим заголовком Cache-Control.
// Чужих файлов в appFS нет, поэтому обход пути невозможен: ServeMux
// нормализует запрос, а ReadFile ищет точное имя.
func (s *Server) handlePWA(w http.ResponseWriter, r *http.Request) {
	// embed.FS — безкорневая ФС: пути относительны каталога пакета, без «/».
	p := strings.TrimPrefix(r.URL.Path, "/")
	if p == "" || p == "app" || p == "app/" {
		p = "app/index.html"
	}
	data, err := appFS.ReadFile(p)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctype, ok := pwaContentTypes[strings.ToLower(path.Ext(p))]
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if p == "app/sw.js" {
		// Скрипт service worker должен быть всегда свежим.
		w.Header().Set("Cache-Control", "no-cache")
	}
	_, _ = w.Write(data)
}

// --- /api/* -----------------------------------------------------------------

func (s *Server) handleNewCode(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireOwner(w, r); !ok {
		return
	}
	code, expiresAt, err := s.pair.NewCode(store.RoleDevice, "web")
	if err != nil {
		s.logf("pair-code/new: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "не удалось создать код"})
		return
	}
	s.mu.Lock()
	s.holder = &heldCode{code: code, expiresAt: expiresAt}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"code":       code,
		"purpose":    store.RoleDevice,
		"expires_at": expiresAt,
	})
}

func (s *Server) handleRevoke(w http.ResponseWriter, r *http.Request) {
	owner, ok := s.requireOwner(w, r)
	if !ok {
		return
	}
	var req struct {
		DeviceID string `json:"device_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.DeviceID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "нужно поле device_id"})
		return
	}
	if err := s.pair.Revoke(req.DeviceID, owner.ID); err != nil {
		switch {
		case errors.Is(err, pairing.ErrOwnerProtected):
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "нельзя отозвать owner-устройство"})
		case errors.Is(err, pairing.ErrNotOwner):
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "отзывать может только owner"})
		case errors.Is(err, store.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "устройство не найдено или уже отозвано"})
		default:
			s.logf("devices/revoke: %v", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "внутренняя ошибка"})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireOwner(w, r); !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"agents":  s.agentViews(r),
		"devices": s.deviceViews(),
		"tunnel":  s.currentTunnelStatus(),
	})
}

// requireOwner аутентифицирует Bearer-токен и проверяет роль owner.
// При неудаче пишет ответ и возвращает ok=false. Токен нигде не логируется.
func (s *Server) requireOwner(w http.ResponseWriter, r *http.Request) (pairing.Device, bool) {
	token := bearerToken(r)
	if token == "" {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "нужен токен устройства (заголовок Authorization: Bearer ...)"})
		return pairing.Device{}, false
	}
	dev, err := s.pair.Authenticate(token)
	if err != nil {
		if errors.Is(err, pairing.ErrTokenRevoked) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "токен отозван"})
		} else {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "неизвестный токен"})
		}
		return pairing.Device{}, false
	}
	if dev.Role != store.RoleOwner {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "нужны права owner"})
		return pairing.Device{}, false
	}
	return dev, true
}

func bearerToken(r *http.Request) string {
	rest, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found {
		return ""
	}
	return strings.TrimSpace(rest)
}

// --- утилиты ----------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// заголовки уже отправлены; сделать нечего
		_ = err
	}
}

func (s *Server) logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "hearthd web: "+format+"\n", args...)
}
