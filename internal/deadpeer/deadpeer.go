// Package deadpeer dials database sockets that give up on a server which
// vanished without closing them (node crash, power loss, a dropped network)
// within 25 seconds. The numbers are the ones the platform uses for its own
// database connections.
package deadpeer

import (
	"context"
	"net"
	"time"
)

// The keepalive numbers. Probes only run while nothing sent is waiting for an
// acknowledgement, so the sockets also carry UnackedTimeout.
const (
	idle     = 10 * time.Second
	interval = 5 * time.Second
	count    = 3
)

// UnackedTimeout is how long bytes this side sent may stay unacknowledged
// before the socket gives up (Linux TCP_USER_TIMEOUT). Without it the kernel
// retransmits to a vanished server for about 16 minutes. It counts what the
// server's kernel has not acknowledged, never how long a statement takes.
const UnackedTimeout = idle + count*interval

// DialContext fits pgconn's DialFunc and go-mysql's Dialer. It sets no connect
// timeout of its own: the caller's context and UnackedTimeout bound the dial.
func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	dialer := net.Dialer{
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: idle, Interval: interval, Count: count},
		Control:         limitUnacked,
	}
	return dialer.DialContext(ctx, network, address)
}
