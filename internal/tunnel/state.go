package tunnel

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// TunnelState — состояние туннеля, сохраняемое в файл (tunnel.json), чтобы
// демон после рестарта мог переподключиться к «осиротевшему» cloudflared
// и сохранить тот же trycloudflare-URL (фаза 3, задача 3).
type TunnelState struct {
	PID       int       `json:"pid"`
	URL       string    `json:"url"`
	StartedAt time.Time `json:"started_at"`
}

// saveState атомарно сохраняет состояние: сначала во временный файл,
// затем переименованием. Возврат ошибки — не критичен для работы туннеля.
func saveState(path string, st TunnelState) error {
	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("сохранение состояния туннеля: разбор json: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("сохранение состояния туннеля: запись %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("сохранение состояния туннеля: переименование %s: %w", path, err)
	}
	return nil
}

// loadState читает состояние. Возвращает (nil, nil), если файла нет;
// (nil, err) — если файл есть, но испорчен.
func loadState(path string) (*TunnelState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("чтение состояния туннеля %s: %w", path, err)
	}
	var st TunnelState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, fmt.Errorf("разбор состояния туннеля %s: %w", path, err)
	}
	return &st, nil
}

// deleteState удаляет файл состояния; отсутствие файла — не ошибка.
func deleteState(path string) error {
	err := os.Remove(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("удаление состояния туннеля %s: %w", path, err)
	}
	return nil
}
