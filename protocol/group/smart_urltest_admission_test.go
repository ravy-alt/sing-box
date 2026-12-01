package group

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func TestSmartPendingTestLimitDuringCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := smartOfflineNode("node", "tcp")
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{MaxTestsPerMinute: 1, MaxPendingTests: 3}, node)
		defer s.Close()
		_, err := s.URLTest(context.Background())
		require.Error(t, err) // Consume the only round allowed in this minute.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		results := make(chan error, 3)
		for range cap(results) {
			go func() { _, err := s.URLTest(ctx); results <- err }()
		}
		synctest.Wait()
		before := time.Now()
		for range 200 {
			_, err = s.URLTest(context.Background())
			require.ErrorIs(t, err, adapter.ErrURLTestQueueFull)
			require.ErrorContains(t, err, "limit=3")
			require.ErrorContains(t, err, `"smart"`)
		}
		require.Equal(t, before, time.Now(), "rejection must not wait for a timer")
		require.EqualValues(t, 1, node.calls.Load())
		s.mu.Lock()
		pending := s.pendingTests
		s.mu.Unlock()
		require.Equal(t, 3, pending)
		cancel()
		for range cap(results) {
			require.ErrorIs(t, <-results, context.Canceled)
		}
		// A cancelled queued request releases capacity for a later caller.
		short, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_, err = s.URLTest(short)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		s.mu.Lock()
		pending = s.pendingTests
		s.mu.Unlock()
		require.Zero(t, pending)
	})
}

func TestSmartPendingTestLimitIncludesActiveRoundFollowers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := smartOfflineNode("node", "tcp")
		node.dial = func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{MaxPendingTests: 2}, node)
		defer s.Close()
		results := make(chan error, 2)
		for range cap(results) {
			go func() { _, err := s.URLTest(context.Background()); results <- err }()
		}
		synctest.Wait()
		_, err := s.URLTest(context.Background())
		require.ErrorIs(t, err, adapter.ErrURLTestQueueFull)
		require.EqualValues(t, 1, node.calls.Load(), "admitted followers share the same round")
		s.PauseUpdates()
		for range cap(results) {
			require.ErrorIs(t, <-results, net.ErrClosed)
		}
		s.mu.Lock()
		pending := s.pendingTests
		s.mu.Unlock()
		require.Zero(t, pending)
	})
}

func TestSmartPreparedTasksShareAndReleaseAdmission(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancelled request", true: "paused group"}[shutdown], func(t *testing.T) {
			node := smartOfflineNode("node", "tcp")
			s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{MaxPendingTests: 1}, node)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			run, err := s.PrepareURLTest(ctx)
			require.NoError(t, err)
			_, err = s.URLTest(context.Background())
			require.ErrorIs(t, err, adapter.ErrURLTestQueueFull)
			if shutdown {
				s.PauseUpdates()
			} else {
				cancel()
			}
			for range 2 {
				_, err = run()
				if shutdown {
					require.ErrorIs(t, err, net.ErrClosed)
				} else {
					require.ErrorIs(t, err, context.Canceled)
				}
			}
			s.mu.Lock()
			pending := s.pendingTests
			s.mu.Unlock()
			require.Zero(t, pending, "reservation is released exactly once")
			require.Zero(t, node.calls.Load())
		})
	}
}
