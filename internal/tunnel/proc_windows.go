//go:build windows

package tunnel

import (
	"os/exec"
	"strconv"
	"strings"
)

// DefaultProcessAlive — есть ли в системе процесс с таким pid.
// На Windows syscall.Kill отсутствует; проверка идёт по списку задач.
func DefaultProcessAlive(pid int) bool {
	out, err := exec.Command("tasklist", "/FI", "PID eq "+strconv.Itoa(pid)).CombinedOutput()
	if err != nil {
		return false
	}
	// tasklist выводит заголовок даже для пустого списка; ищем pid в выводе.
	return strings.Contains(string(out), strconv.Itoa(pid))
}

// DefaultProcessName — имя образа процесса (ImageName из tasklist).
func DefaultProcessName(pid int) string {
	out, err := exec.Command("tasklist", "/FI", "PID eq "+strconv.Itoa(pid), "/FO", "CSV", "/NH").CombinedOutput()
	if err != nil {
		return ""
	}
	// CSV: "image.exe","pid","services",...
	line := string(out)
	if !strings.HasPrefix(line, "\"") {
		return ""
	}
	end := strings.Index(line[1:], "\"")
	if end < 0 {
		return ""
	}
	return line[1 : 1+end]
}

// DefaultProcessKill принудительно завершает процесс с заданным pid.
func DefaultProcessKill(pid int) error {
	return exec.Command("taskkill", "/PID", strconv.Itoa(pid), "/F").Run()
}
