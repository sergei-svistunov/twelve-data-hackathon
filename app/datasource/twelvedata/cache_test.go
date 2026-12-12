package twelvedata

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestJoinedCallRetriesWhenTheFirstCallerIsCanceled(t *testing.T) {
	var c cache
	first, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	go func() {
		_, _ = c.do(first, "k", time.Minute, func() (any, error) {
			close(started)
			<-first.Done()
			return nil, first.Err()
		})
	}()
	<-started
	got := make(chan error, 1)
	go func() {
		v, err := c.do(context.Background(), "k", time.Minute, func() (any, error) { return 42, nil })
		if err == nil && v != 42 {
			err = errors.New("wrong value")
		}
		got <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-got; err != nil {
		t.Fatalf("a live caller must not get another caller's cancellation: %v", err)
	}
}
