package web

import (
	"embed"
	"encoding/json"
	"html/template"
	"net/http"
	"net/url"
	"time"

	"github.com/NordSteph/hearth/internal/wizard"
)

//go:embed pages/wizard.html
var wizardPageFS embed.FS

var wizardTmpl = template.Must(template.ParseFS(wizardPageFS, "pages/wizard.html"))

// SetTunnelConsentHook регистрирует callback, который вызывается после того,
// как пользователь дал согласие на облачный туннель и конфиг сохранён
// (запуск туннеля в рантайме — см. tunnelRuntime в cmd/hearthd).
func (s *Server) SetTunnelConsentHook(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tunnelConsentHook = fn
}

func (s *Server) currentTunnelConsentHook() func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tunnelConsentHook
}

// SetAutostartController регистрирует управление автозапуском из мастера
// (шаг 1 §5.4). Без контроллера эндпоинт отвечает 501.
func (s *Server) SetAutostartController(fn func(enable bool) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.autostartController = fn
}

func (s *Server) currentAutostartController() func(bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.autostartController
}

// wizardGate читает состояние мастера; если мастер уже пройден — отвечает
// 410 Gone (мастер — одноразовый flow первого запуска) и возвращает ok=false.
// Повреждённый файл — fail-open: логируем и считаем состояние нулевым.
func (s *Server) wizardGate(w http.ResponseWriter) (wizard.State, bool) {
	st, err := wizard.Load(s.cfg.DataDir)
	if err != nil {
		s.logf("wizard: %v (использую свежее состояние)", err)
		st = wizard.State{}
	}
	if st.Completed {
		writeJSON(w, http.StatusGone, map[string]string{"error": "мастер уже пройден"})
		return st, false
	}
	return st, true
}

// handleWizardPage отдаёт страницу мастера первого запуска.
func (s *Server) handleWizardPage(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.wizardGate(w); !ok {
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if err := wizardTmpl.Execute(w, nil); err != nil {
		s.logf("wizard page: %v", err)
	}
}

// handleWizardState отдаёт состояние мастера для страницы: completed,
// согласие на туннель, список агентов, статус туннеля, локальный URL и
// активный код сопряжения (та же модель доступа, что и у серверной страницы).
func (s *Server) handleWizardState(w http.ResponseWriter, r *http.Request) {
	st, ok := s.wizardGate(w)
	if !ok {
		return
	}
	// Админка (и сам мастер) живут на админском листенере (Hearth v1,
	// этап 2); если адрес не задан (конфигурация, собранная вручную),
	// показываем публичный.
	localAddr := s.cfg.AdminListenAddr
	if localAddr == "" {
		localAddr = s.cfg.ListenAddr
	}
	reg := map[string]any{
		"completed":      st.Completed,
		"tunnel_consent": st.TunnelConsent,
		"local_url":      "http://" + qrHost(localAddr),
		"agents":         s.agentViews(r),
		"tunnel":         s.currentTunnelStatus(),
	}
	if code, exp, active := s.activeCode(); active {
		reg["code"] = code
		reg["qr_url"] = "/qr.png?code=" + url.QueryEscape(code)
		reg["expires_at"] = exp.Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, reg)
}

// handleWizardConsent — шаг 3 мастера: согласие на облачный туннель.
// consent=true: сохраняет cfg.Tunnel.Enabled=true (формат конфига не меняется),
// пишет wizard.json и дёргает hook рантайм-запуска туннеля.
// consent=false: только фиксирует выбор (локальный режим).
func (s *Server) handleWizardConsent(w http.ResponseWriter, r *http.Request) {
	st, ok := s.wizardGate(w)
	if !ok {
		return
	}
	var req struct {
		Consent bool `json:"consent"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "нужно поле consent (bool)"})
		return
	}
	st.TunnelConsent = req.Consent
	if req.Consent {
		s.cfg.Tunnel.Enabled = true
		if err := s.cfg.Save(); err != nil {
			s.logf("wizard: сохранить конфиг: %v", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "не удалось сохранить конфиг"})
			return
		}
	}
	if err := st.Save(s.cfg.DataDir); err != nil {
		s.logf("wizard: сохранить состояние: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "не удалось сохранить состояние мастера"})
		return
	}
	if req.Consent {
		if fn := s.currentTunnelConsentHook(); fn != nil {
			fn()
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "tunnel": s.currentTunnelStatus()})
}

// handleWizardComplete — шаг 4: пользователь завершил мастер.
func (s *Server) handleWizardComplete(w http.ResponseWriter, r *http.Request) {
	st, ok := s.wizardGate(w)
	if !ok {
		return
	}
	st.Completed = true
	st.CompletedAt = time.Now().Format(time.RFC3339)
	if err := st.Save(s.cfg.DataDir); err != nil {
		s.logf("wizard: сохранить состояние: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "не удалось сохранить состояние мастера"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleWizardAutostart — шаг 1: включить/выключить автозапуск из мастера.
// Требует контроллер, зарегистрированный из main.go; иначе 501.
func (s *Server) handleWizardAutostart(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.wizardGate(w); !ok {
		return
	}
	fn := s.currentAutostartController()
	if fn == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "автозапуск недоступен в этой сборке"})
		return
	}
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "нужно поле enabled (bool)"})
		return
	}
	if err := fn(req.Enabled); err != nil {
		s.logf("wizard: автозапуск: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "не удалось изменить автозапуск"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "enabled": req.Enabled})
}
