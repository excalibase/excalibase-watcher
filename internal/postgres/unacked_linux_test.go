package postgres

import (
	"context"
	"net"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
)

// EXC-1043: a server that vanishes without closing its sockets leaves sent
// bytes unacknowledged, and the kernel retransmits them for about 16 minutes
// unless the socket carries its own limit.
func TestDatabaseSockets_LimitUnackedBytes(t *testing.T) {
	cases := map[string]func(ctx context.Context, url string){
		"replication": func(ctx context.Context, url string) {
			l := &Listener{cfg: urlConfig(url)}
			if conn, err := l.openReplicationConn(ctx); err == nil {
				_ = conn.Close(ctx)
			}
		},
		"standard": func(ctx context.Context, url string) {
			if conn, err := connectStandard(ctx, urlConfig(url)); err == nil {
				_ = conn.Close(ctx)
			}
		},
		"maintenance pool": func(ctx context.Context, url string) {
			pool, err := newMaintenancePool(ctx, urlConfig(url))
			if err != nil {
				return
			}
			defer pool.Close()
			_ = pool.Ping(ctx)
		},
		"snapshot": func(ctx context.Context, url string) {
			_ = RunChunkedSnapshot(ctx, url, "public", nil, 10, func(cdc.Event) {})
		},
	}
	for name, open := range cases {
		t.Run(name, func(t *testing.T) {
			addr, accepted := silentServer(t)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				open(ctx, "postgres://u@"+addr.String()+"/d?sslmode=disable")
			}()
			// The server never answers, so the socket is open while it is read.
			server := <-accepted
			got := userTimeoutToPort(t, addr.Port)
			cancel()
			_ = server.Close()
			<-done
			if got != 25000 {
				t.Errorf("TCP_USER_TIMEOUT = %s ms, want 25000", strconv.Itoa(got))
			}
		})
	}
}

func urlConfig(url string) config.PostgresConfig {
	return config.PostgresConfig{URL: url, SlotName: "test_slot", PublicationName: "test_pub"}
}

func silentServer(t *testing.T) (*net.TCPAddr, <-chan net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	return ln.Addr().(*net.TCPAddr), accepted
}

// userTimeoutToPort finds this process's socket connected to port.
func userTimeoutToPort(t *testing.T, port int) int {
	t.Helper()
	for fd := 3; fd < 1024; fd++ {
		peer, err := unix.Getpeername(fd)
		if in4, ok := peer.(*unix.SockaddrInet4); err == nil && ok && in4.Port == port {
			ms, err := unix.GetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
			if err != nil {
				t.Fatal(err)
			}
			return ms
		}
	}
	t.Fatalf("no socket connected to port %d", port)
	return 0
}
