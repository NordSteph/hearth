// Package autostart регистрирует и снимает hearthd с автозапуска в сессии
// пользователя через ключ реестра HKCU Run (без прав администратора).
package autostart

import (
	"errors"
	"os/exec"
	"strings"
)

const (
	// RunKey — путь ключа HKCU Run (автозапуск в сессии пользователя).
	RunKey = `Software\Microsoft\Windows\CurrentVersion\Run`
	// ValueName — имя Run-значения Hearth.
	ValueName = "Hearth"
)

// Backend абстрагирует операции реестра над RunKey (ради тестируемости).
type Backend interface {
	// SetValue пишет значение name = data под RunKey.
	SetValue(name, data string) error
	// DeleteValue удаляет значение name под RunKey.
	DeleteValue(name string) error
	// Value возвращает данные значения name; ("", false, nil), если нет.
	Value(name string) (string, bool, error)
}

// CommandRunner выполняет системную команду с аргументами и возвращает
// объединённый вывод (stdout+stderr).
type CommandRunner interface {
	Run(name string, args ...string) (string, error)
}

type execRunner struct{}

func (execRunner) Run(name string, args ...string) (string, error) {
	out, err := exec.Command(name, args...).CombinedOutput()
	return string(out), err
}

// regBackend — Backend поверх reg.exe (HKCU Run, без прав администратора).
type regBackend struct {
	runner CommandRunner
}

// NewRegBackend создаёт Backend, использующий настоящий reg.exe.
func NewRegBackend() Backend { return regBackend{runner: execRunner{}} }

func (b regBackend) SetValue(name, data string) error {
	args := []string{"add", `HKCU\` + RunKey, "/v", name, "/t", "REG_SZ", "/d", data, "/f"}
	_, err := b.runner.Run("reg.exe", args...)
	return err
}

func (b regBackend) DeleteValue(name string) error {
	args := []string{"delete", `HKCU\` + RunKey, "/v", name, "/f"}
	_, err := b.runner.Run("reg.exe", args...)
	return err
}

func (b regBackend) Value(name string) (string, bool, error) {
	out, err := b.runner.Run("reg.exe", "query", `HKCU\`+RunKey, "/v", name)
	if err != nil {
		// reg query возвращает ненулевой код, когда значение отсутствует;
		// отсутствие значения — это не ошибка.
		return "", false, nil
	}
	// Вывод reg query содержит строку вида:
	//     Hearth    REG_SZ    C:\путь\hearthd.exe
	// Данные = всё после токена типа (REG_SZ).
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		idx := strings.Index(line, "REG_SZ")
		if idx < 0 {
			continue
		}
		data := strings.TrimSpace(line[idx+len("REG_SZ"):])
		return data, data != "", nil
	}
	return "", false, nil
}

// Manager регистрирует/снимает исполняемый файл hearthd с автозапуска.
type Manager struct {
	backend Backend
}

// NewManager создаёт Manager над данным реестровым бэкендом.
func NewManager(b Backend) *Manager { return &Manager{backend: b} }

// Install пишет Run-значение, указывающее на exePath.
func (m *Manager) Install(exePath string) error {
	if strings.TrimSpace(exePath) == "" {
		return errors.New("autostart: пустой путь исполняемого файла")
	}
	return m.backend.SetValue(ValueName, exePath)
}

// Uninstall удаляет Run-значение.
func (m *Manager) Uninstall() error {
	return m.backend.DeleteValue(ValueName)
}

// Installed сообщает, есть ли Run-значение и указывает ли оно на exePath.
func (m *Manager) Installed(exePath string) (present bool, matches bool, err error) {
	data, ok, err := m.backend.Value(ValueName)
	if err != nil || !ok {
		return ok, false, err
	}
	return true, strings.EqualFold(unquote(data), unquote(exePath)), nil
}

// unquote снимает опекающие кавычки (если есть) со значения реестра.
func unquote(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}
