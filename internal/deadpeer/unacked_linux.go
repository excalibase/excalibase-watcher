package deadpeer

import (
	"fmt"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// limitUnacked is the dialer's Control: it puts UnackedTimeout on a TCP socket
// before it connects, so the SYN is bounded too. A Unix socket has no network
// to lose and is left alone.
func limitUnacked(network, _ string, conn syscall.RawConn) error {
	if !strings.HasPrefix(network, "tcp") {
		return nil
	}
	var setErr error
	if err := conn.Control(func(fd uintptr) {
		setErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(UnackedTimeout.Milliseconds()))
	}); err != nil {
		return err
	}
	if setErr != nil {
		return fmt.Errorf("set TCP_USER_TIMEOUT: %w", setErr)
	}
	return nil
}
