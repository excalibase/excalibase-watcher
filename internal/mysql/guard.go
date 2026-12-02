package mysql

import (
	"context"
	"fmt"
	"time"
)

// guardInterval is how often a running watcher asks the server whether its
// binlog still holds whole rows.
const guardInterval = 5 * time.Second

// guardReadTimeout is how long one read of the settings may take: canal's
// connection has no read timeout, and a server that accepts and never answers
// would otherwise hang the guard (and canal's lock with it).
const guardReadTimeout = 10 * time.Second

// watchSettings re-reads the server's binlog settings until ctx ends and calls
// stop once, with the reason, when they no longer hold whole rows or cannot be
// read: a watcher that cannot tell whether the image is whole must not publish.
func watchSettings(ctx context.Context, every, within time.Duration, read func() (serverSettings, error), stop func(error)) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := checkSettings(within, read); err != nil {
				stop(err)
				return
			}
		}
	}
}

func checkSettings(within time.Duration, read func() (serverSettings, error)) error {
	settings, err := readWithin(within, read)
	if err != nil {
		return fmt.Errorf("%w: the binlog settings could not be read while streaming: %v", ErrServerNotReady, err)
	}
	return settingsDrift(settings)
}

type settingsAnswer struct {
	settings serverSettings
	err      error
}

// readWithin gives up on a read that outlasts the limit; the read itself ends
// when its connection does, since nothing can interrupt it.
func readWithin(limit time.Duration, read func() (serverSettings, error)) (serverSettings, error) {
	answer := make(chan settingsAnswer, 1)
	go func() {
		settings, err := read()
		answer <- settingsAnswer{settings, err}
	}()
	select {
	case result := <-answer:
		return result.settings, result.err
	case <-time.After(limit):
		return serverSettings{}, fmt.Errorf("no answer within %s", limit)
	}
}
