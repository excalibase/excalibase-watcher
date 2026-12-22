package mysql

import (
	"context"
	"net"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/excalibase/watcher-go/internal/config"
)

// EXC-1043: canal dials the stream and its own queries through this dialer.
func TestCanalDialer_LimitsUnackedBytes(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	listener := &Listener{cfg: config.MySQLConfig{Host: ln.Addr().String(), CACert: newTestCA(t).pem}}
	cfg, err := listener.buildCanalConfig()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := cfg.Dialer(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var ms int
	var getErr error
	if err := raw.Control(func(fd uintptr) {
		ms, getErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
	}); err != nil || getErr != nil {
		t.Fatal(err, getErr)
	}
	if ms != 25000 {
		t.Errorf("TCP_USER_TIMEOUT = %d ms, want 25000", ms)
	}
}
