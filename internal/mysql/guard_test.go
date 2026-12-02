package mysql

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestGuardRefusesASettingThatDriftedAfterStart(t *testing.T) {
	drifted := goodSettings()
	drifted.RowImage = "MINIMAL"

	err := settingsDrift(drifted)

	if !errors.Is(err, ErrServerNotReady) {
		t.Fatalf("err = %v, want ErrServerNotReady", err)
	}
}

func TestGuardAcceptsTheSoundSettings(t *testing.T) {
	if err := settingsDrift(goodSettings()); err != nil {
		t.Fatal(err)
	}
}

func TestGuardStopsStreamingTheMomentASettingDrifts(t *testing.T) {
	var reads atomic.Int32
	read := func() (serverSettings, error) {
		if reads.Add(1) < 3 {
			return goodSettings(), nil
		}
		drifted := goodSettings()
		drifted.RowImage = "NOBLOB"
		return drifted, nil
	}
	stopped := make(chan error, 1)

	go watchSettings(context.Background(), time.Millisecond, time.Second, read, func(err error) { stopped <- err })

	select {
	case err := <-stopped:
		if !errors.Is(err, ErrServerNotReady) {
			t.Fatalf("err = %v, want ErrServerNotReady", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a drifted setting did not stop streaming")
	}
}

// A server that cannot be asked is not trusted either: publishing without
// knowing the image is whole is what the guard exists to prevent.
func TestGuardStopsStreamingWhenTheServerCannotBeAsked(t *testing.T) {
	read := func() (serverSettings, error) { return serverSettings{}, errors.New("connection refused") }
	stopped := make(chan error, 1)

	go watchSettings(context.Background(), time.Millisecond, time.Second, read, func(err error) { stopped <- err })

	select {
	case err := <-stopped:
		if err == nil {
			t.Fatal("expected an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an unreadable server did not stop streaming")
	}
}

func TestGuardEndsQuietlyWhenTheListenerStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	read := func() (serverSettings, error) { return goodSettings(), nil }
	done := make(chan struct{})

	go func() {
		watchSettings(ctx, time.Millisecond, time.Second, read, func(error) { t.Error("stopped streaming for no reason") })
		close(done)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the guard outlived the listener")
	}
}

// A server that accepts the connection and never answers must not hang the
// guard: a read that outlasts its limit counts as unreadable.
func TestGuardStopsStreamingWhenTheServerNeverAnswers(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	read := func() (serverSettings, error) {
		<-release
		return goodSettings(), nil
	}
	stopped := make(chan error, 1)

	go watchSettings(context.Background(), time.Millisecond, 50*time.Millisecond, read, func(err error) { stopped <- err })

	select {
	case err := <-stopped:
		if !errors.Is(err, ErrServerNotReady) {
			t.Fatalf("err = %v, want ErrServerNotReady", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a hung read never stopped streaming")
	}
}
