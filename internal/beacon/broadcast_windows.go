//go:build windows

package beacon

import (
	"net"
	"syscall"
)

// setSocketBroadcast включает опцию сокета SO_BROADCAST, чтобы посылку
// на широковещательный адрес (255.255.255.255) допускала ОС. У
// net.UDPConn публичного метода для этого нет, поэтому используем
// SyscallConn. Ошибка не критична: для unicast (тесты на loopback)
// опция не нужна. На Windows дескриптор — syscall.Handle.
func setSocketBroadcast(conn *net.UDPConn) {
	rc, err := conn.SyscallConn()
	if err != nil {
		return
	}
	_ = rc.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, syscall.SO_BROADCAST, 1)
	})
}
