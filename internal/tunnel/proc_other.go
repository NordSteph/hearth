//go:build !windows

package tunnel

import (
	"os"
	"strconv"
	"syscall"
)

// DefaultProcessAlive — есть ли в системе процесс с таким pid.
func DefaultProcessAlive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	// На unix FindProcess всегда успешен — сигналим 0 для проверки.
	return p.Signal(syscall.Signal(0)) == nil
}

// DefaultProcessName — имя образа процесса (через /proc на Linux, иначе пусто).
func DefaultProcessName(pid int) string {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/comm")
	if err != nil {
		return ""
	}
	name := string(data)
	if len(name) > 0 && name[len(name)-1] == '\n' {
		name = name[:len(name)-1]
	}
	return name
}

// DefaultProcessKill принудительно завершает процесс с заданным pid.
func DefaultProcessKill(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Kill()
}
