package main

import (
	"log"
	"net"
	"os/exec"
	"runtime"
	"time"

	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/web"
	"github.com/NordSteph/hearth/internal/wizard"
)

// openBrowser открывает URL в браузере по умолчанию. Пакетная переменная —
// подменяется в тестах; на Windows используется rundll32 (без зависимостей).
var openBrowser = func(u string) error {
	switch runtime.GOOS {
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", u).Start()
	case "darwin":
		return exec.Command("open", u).Start()
	default:
		return exec.Command("xdg-open", u).Start()
	}
}

// waitForListen ждёт до d, пока адрес начнёт принимать соединения, чтобы
// браузер не открыл страницу раньше демона. Возвращаетtrue, если порт открылся.
func waitForListen(addr string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			c.Close()
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

// maybeOpenWizard автоматически открывает в браузере мастер первого запуска
// (фаза 5, §5.4), если мастер ещё не пройден. Мастер живёт на админском
// листенере (Hearth v1, этап 2, ТЗ «Безопасность»), а не на публичном.
// Повреждённый wizard.json — fail-open: логируем и открываем мастер заново.
func maybeOpenWizard(cfg *config.Config) {
	st, err := wizard.Load(cfg.DataDir)
	if err != nil {
		log.Printf("wizard: %v (открываю мастер заново)", err)
	} else if st.Completed {
		return
	}
	adminAddr := cfg.AdminListenAddr
	if adminAddr == "" {
		adminAddr = config.DefaultAdminListenAddr
	}
	u := "http://" + web.HostForQR(adminAddr) + "/wizard"
	if err := openBrowser(u); err != nil {
		log.Printf("wizard: не удалось открыть браузер: %v — откройте %s вручную", err, u)
	}
}
