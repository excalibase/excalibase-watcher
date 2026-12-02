package mysql

import (
	"context"
	"fmt"
	"time"
)

// guardInterval is how often a running watcher asks the server whether its
// binlog still holds whole rows.
const guardInterval = 5 * time.Second

// watchSettings re-reads the server's binlog settings until ctx ends and calls
// stop once, with the reason, when they no longer hold whole rows or cannot be
// read: a watcher that cannot tell whether the image is whole must not publish.
func watchSettings(ctx context.Context, every time.Duration, read func() (serverSettings, error), stop func(error)) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := checkSettings(read); err != nil {
				stop(err)
				return
			}
		}
	}
}

func checkSettings(read func() (serverSettings, error)) error {
	settings, err := read()
	if err != nil {
		return fmt.Errorf("%w: the binlog settings could not be read while streaming: %v", ErrServerNotReady, err)
	}
	return settingsDrift(settings)
}
