//go:build !linux

package deadpeer

import "syscall"

// limitUnacked does nothing where TCP_USER_TIMEOUT does not exist: the socket
// keeps the operating system's own retransmission limit.
func limitUnacked(string, string, syscall.RawConn) error { return nil }
