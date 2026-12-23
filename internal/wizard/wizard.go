// Package wizard хранит состояние мастера первого запуска (фаза 5, §5.4
// дизайн-дока): прошёл ли пользователь мастер, дал ли согласие на облачный
// туннель. Состояние — небольшой JSON-файл wizard.json в каталоге данных;
// формат конфига демона (config.json) мастер не меняет.
package wizard

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// FileName — имя файла состояния мастера в каталоге данных.
const FileName = "wizard.json"

// State — состояние мастера первого запуска.
type State struct {
	// Completed — пользователь дошёл до конца мастера и нажал «Готово».
	Completed bool `json:"completed"`
	// TunnelConsent — дано ли согласие на облачный туннель (шаг 3).
	TunnelConsent bool `json:"tunnel_consent"`
	// CompletedAt — время завершения мастера (RFC3339), пусто если не завершён.
	CompletedAt string `json:"completed_at,omitempty"`
}

// Load читает состояние мастера из каталога данных. Отсутствующий файл —
// это нормальное состояние «мастер ещё не пройден» (zero State, nil error).
// Повреждённый файл — ошибка: вызывающий код решает,fail-open или логировать.
func Load(dir string) (State, error) {
	data, err := os.ReadFile(filepath.Join(dir, FileName))
	if os.IsNotExist(err) {
		return State{}, nil
	}
	if err != nil {
		return State{}, fmt.Errorf("read %s: %w", FileName, err)
	}
	var st State
	if err := json.Unmarshal(data, &st); err != nil {
		return State{}, fmt.Errorf("parse %s: %w", FileName, err)
	}
	return st, nil
}

// Save атомарно записывает состояние мастера в каталог данных (создаёт каталог
// при необходимости). Временный файл + rename, чтобы демон не увидел полуписанный JSON.
func (s State) Save(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("encode wizard state: %w", err)
	}
	tmp := filepath.Join(dir, FileName+".tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, FileName)); err != nil {
		return fmt.Errorf("rename %s: %w", tmp, err)
	}
	return nil
}
