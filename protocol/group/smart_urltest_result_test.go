package group

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func smartPendingCleanupFixture(t *testing.T, tcpHealthy bool) (*SmartURLTest, *smartTestManager, *smartTestOutbound, func()) {
	t.Helper()
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	node := smartOfflineNode("node", "tcp", "udp")
	if tcpHealthy {
		node.dial = smartHealthyHTTP
	}
	node.udpDial = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		<-release // Model a transport that outlives the probe deadline.
		return nil, errors.New("offline")
	}
	s, manager := smartFixture(t, option.SmartURLTestOutboundOptions{
		URL: "http://probe.test/", MaxPendingTests: 1,
		UDPTest: &option.UDPTestOptions{Timeout: badoption.Duration(time.Second)},
	}, node)
	return s, manager, node, unblock
}

func TestSmartReadyResultsDoNotWaitForCleanup(t *testing.T) {
	for _, healthy := range []bool{true, false} {
		t.Run(map[bool]string{true: "successful TCP", false: "failed TCP"}[healthy], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, _, node, unblock := smartPendingCleanupFixture(t, healthy)
				defer unblock()
				defer s.Close()
				go s.schedule()
				synctest.Wait()
				time.Sleep(2 * time.Second)
				synctest.Wait()
				s.mu.Lock()
				round := s.round
				s.mu.Unlock()
				require.NotNil(t, round)
				select {
				case <-round.ready:
				default:
					t.Fatal("results are not ready after the UDP deadline")
				}
				select {
				case <-round.done:
					t.Fatal("cleanup must still own the active round")
				default:
				}
				for range 3 {
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					before := time.Now()
					result, err := s.URLTest(ctx)
					cancel()
					if healthy {
						require.NoError(t, err)
						require.Positive(t, result[node.Tag()])
						delete(result, node.Tag()) // Returned maps must not mutate the shared result.
					} else {
						require.ErrorContains(t, err, "all TCP probes failed")
						require.NotErrorIs(t, err, context.DeadlineExceeded)
					}
					require.Equal(t, before, time.Now(), "ready results should return immediately")
					s.mu.Lock()
					pending := s.pendingTests
					s.mu.Unlock()
					require.Zero(t, pending, "result readers must release admission before cleanup ends")
				}
				// Result readers and repeated automatic requests cannot bypass
				// the cleanup barrier, even after the rolling budget has expired.
				for range 100 {
					s.requestTest()
				}
				time.Sleep(2 * time.Minute)
				synctest.Wait()
				require.EqualValues(t, 2, node.calls.Load())
				unblock()
				<-round.done
			})
		})
	}
}

func TestSmartFinalizedPartialResultsRemainReadable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, node, unblock := smartPendingCleanupFixture(t, true)
		defer unblock()
		defer s.Close()
		round, _, err := s.startTest(false)
		require.NoError(t, err)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		<-round.ready
		// A caller deadline can race the ready notification. The partial path
		// must read committed results rather than try to finalize them again.
		partial := s.partialTestResult(round)
		require.Positive(t, partial[node.Tag()])
		delete(partial, node.Tag())
		require.Positive(t, s.partialTestResult(round)[node.Tag()])
		s.history.StoreURLTestHistory(node.Tag(), &adapter.URLTestHistory{URL: s.options.URL, Time: time.Now(), Delay: 77})
		require.Positive(t, s.partialTestResult(round)[node.Tag()])
		require.EqualValues(t, 77, s.history.LoadURLTestHistory(node.Tag(), s.options.URL).Delay)
		s.members.Updates().Notify()
		require.Nil(t, s.partialTestResult(round), "superseded membership must not return old results")
		_, err = s.testResult(round)
		require.ErrorIs(t, err, errSmartMembersChanged)
	})
}

func TestSmartReadyResultRetryWaitsForObsoleteCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, manager, oldNode, unblock := smartPendingCleanupFixture(t, true)
		defer unblock()
		defer s.Close()
		round, _, err := s.startTest(false)
		require.NoError(t, err)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		<-round.ready
		replacement := smartNode(oldNode.Tag(), smartHealthyHTTP)
		manager.set(replacement)
		s.members.Updates().Notify()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		resultCh := make(chan map[string]uint16, 1)
		errCh := make(chan error, 1)
		go func() { result, err := s.URLTest(ctx); resultCh <- result; errCh <- err }()
		synctest.Wait()
		require.Empty(t, errCh, "do not return the obsolete ready result")
		require.Zero(t, replacement.calls.Load(), "do not start another round during cleanup")
		unblock()
		synctest.Wait()
		require.NoError(t, <-errCh)
		require.Positive(t, (<-resultCh)[replacement.Tag()])
		require.EqualValues(t, 2, replacement.calls.Load())
	})
}

func TestSmartReadyResultsRespectCancellationAndMembership(t *testing.T) {
	for _, mode := range []string{"cancelled", "paused", "obsolete"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, _, _, unblock := smartPendingCleanupFixture(t, true)
				defer unblock()
				defer s.Close()
				round, _, err := s.startTest(false)
				require.NoError(t, err)
				time.Sleep(2 * time.Second)
				synctest.Wait()
				<-round.ready
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				var expected error
				switch mode {
				case "cancelled":
					cancel()
					expected = context.Canceled
				case "paused":
					s.PauseUpdates()
					expected = net.ErrClosed
				case "obsolete":
					s.members.Updates().Notify()
					expected = context.DeadlineExceeded
				}
				result, err := s.URLTest(ctx)
				require.Nil(t, result)
				require.ErrorIs(t, err, expected)
				s.mu.Lock()
				pending := s.pendingTests
				s.mu.Unlock()
				require.Zero(t, pending)
			})
		})
	}
}
