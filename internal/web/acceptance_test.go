package web

import (
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
)

// TestAcceptance_Stage2_ValidCodeStillHiddenFromPublic — приёмка Hearth v1,
// этап 2, ТЗ «Безопасность»: по внешнему адресу нельзя получить код
// сопряжения, даже когда код активен. Публичный листенер (уходит в туннель)
// не отдаёт /qr.png; на админском листенере (127.0.0.1) QR рисуется штатно.
func TestAcceptance_Stage2_ValidCodeStillHiddenFromPublic(t *testing.T) {
	env := newTestEnv(t)
	// Владелец выдаёт код через админский API.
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
	// Внешний адрес: QR с активным кодом — 404 (маршрута нет на публичном
	// листенере; ТЗ: проверка по IP не помогает, разделение портами).
	qrPath := "/qr.png?code=" + url.QueryEscape(out.Code)
	presp, err := http.Get(env.srv.URL + qrPath)
	if err != nil {
		t.Fatalf("GET public /qr.png: %v", err)
	}
	presp.Body.Close()
	if presp.StatusCode != http.StatusNotFound {
		t.Errorf("GET /qr.png на публичном листенере: status = %d, want 404", presp.StatusCode)
	}
	// Админский листенер: QR рисуется (200, PNG-магия). Hearth v1, этап 6:
	// гейт туннеля снят online-статусом — смысл приёмки не меняется:
	// публичный листенер код по-прежнему не отдаёт.
	env.web.SetTunnelStatus(func() TunnelStatus {
		return TunnelStatus{Status: "online", URL: "https://abc-xyz.trycloudflare.com"}
	})
	aresp, body := get(t, env, qrPath)
	if aresp.StatusCode != http.StatusOK {
		t.Fatalf("GET /qr.png на админском листенере: status = %d, want 200", aresp.StatusCode)
	}
	if len(body) < 4 || body[0] != 0x89 || body[1] != 'P' || body[2] != 'N' || body[3] != 'G' {
		t.Errorf("тело не PNG: первые байты %x", []byte(body[:min(len(body), 8)]))
	}
}
