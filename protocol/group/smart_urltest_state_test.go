package group

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

type smartRecoveryGate struct {
	*smartTestOutbound
	enabled         atomic.Bool
	calls           atomic.Int32
	entered, resume chan struct{}
}

func (n *smartRecoveryGate) Network() []string {
	// Stop the UDP pass after the recovery check has read healthy TCP history.
	// Completing a failed round here must invalidate that earlier observation.
	if n.enabled.Load() && n.calls.Add(1) == 3 {
		close(n.entered)
		<-n.resume
	}
	return n.Adapter.Network()
}

func TestSmartRecoveryRechecksConcurrentCompletion(t *testing.T) {
	for _, mode := range []string{"admission", "periodic timer"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release, resume := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				continueRead := sync.OnceFunc(func() { close(resume) })
				defer unblock()
				defer continueRead()
				node := &smartRecoveryGate{smartTestOutbound: smartOfflineNode("node", "tcp"), entered: make(chan struct{}), resume: resume}
				node.dial = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					<-release
					return nil, errors.New("offline")
				}
				s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{
					MinTestInterval: badoption.Duration(time.Second), RecoveryInterval: badoption.Duration(30 * time.Second),
				}, node)
				defer s.Close()
				s.history.StoreURLTestHistory(node.Tag(), &adapter.URLTestHistory{URL: s.options.URL, Time: time.Now().Add(-time.Second), Delay: 10})
				original, _, err := s.startTest(false)
				require.NoError(t, err)
				synctest.Wait()
				node.enabled.Store(true)
				type decision struct {
					started bool
					wait    time.Duration
					err     error
				}
				decisions := make(chan decision, 1)
				go func() {
					if mode == "periodic timer" {
						decisions <- decision{wait: s.nextPeriodicDelay()}
					} else {
						round, wait, err := s.startTest(true)
						decisions <- decision{started: round != nil, wait: wait, err: err}
					}
				}()
				synctest.Wait()
				select {
				case <-node.entered:
				default:
					t.Fatal("recovery decision did not reach the concurrent completion window")
				}
				time.Sleep(5 * time.Second)
				unblock()
				<-original.done
				synctest.Wait()
				continueRead()
				got := <-decisions
				require.NoError(t, got.err)
				require.False(t, got.started, "do not start a round using the pre-completion healthy state")
				require.Equal(t, 30*time.Second, got.wait, "recovery cadence starts at the new completion")
				require.EqualValues(t, 1, node.smartTestOutbound.calls.Load())
			})
		})
	}
}

func smartNestedResultFixture(t *testing.T, previous, current *smartTestOutbound) (*SmartURLTest, *Selector) {
	t.Helper()
	s, manager := smartFixture(t, option.SmartURLTestOutboundOptions{
		URL: "http://parent.test/", MaxPendingTests: 1,
		UDPTest: &option.UDPTestOptions{Timeout: badoption.Duration(5 * time.Second)},
	}, smartNode("outer", nil))
	manager.set(previous)
	manager.set(current)
	raw, err := NewSelector(s.ctx, nil, logger.NOP(), "inner", option.SelectorOutboundOptions{
		Outbounds: []string{previous.Tag(), current.Tag()}, Default: previous.Tag(),
	})
	require.NoError(t, err)
	inner := raw.(*Selector)
	manager.set(inner)
	raw, err = NewSelector(s.ctx, nil, logger.NOP(), "outer", option.SelectorOutboundOptions{Outbounds: []string{inner.Tag()}})
	require.NoError(t, err)
	manager.set(raw)
	s.members.Updates().Notify()
	require.True(t, inner.SelectOutbound(previous.Tag()))
	return s, inner
}

func TestSmartResultsFollowCurrentNestedLeaf(t *testing.T) {
	for _, ready := range []bool{false, true} {
		for _, tc := range []struct {
			name                  string
			previousOK, currentOK bool
		}{
			{"healthy to failed", true, false},
			{"healthy to healthy", true, true},
			{"failed to healthy", false, true},
		} {
			stage := "partial/"
			if ready {
				stage = "ready/"
			}
			t.Run(stage+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					release := make(chan struct{})
					defer close(release)
					previous := smartOfflineNode("previous", "tcp", "udp")
					if tc.previousOK {
						previous.dial = smartHealthyHTTP
					}
					previous.udpDial = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
						<-release
						return nil, errors.New("offline")
					}
					current := smartOfflineNode("current", "tcp", "udp")
					if tc.currentOK {
						current.dial = func(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
							time.Sleep(20 * time.Millisecond)
							return smartHealthyHTTP(ctx, network, dst)
						}
					}
					s, inner := smartNestedResultFixture(t, previous, current)
					defer s.Close()
					round, _, err := s.startTest(false)
					require.NoError(t, err)
					if ready {
						time.Sleep(6 * time.Second)
					} else {
						time.Sleep(time.Second)
					}
					synctest.Wait()
					select {
					case <-round.ready:
						require.True(t, ready)
					default:
						require.False(t, ready)
					}
					revision, _ := s.members.Updates().State()
					require.True(t, inner.SelectOutbound(current.Tag()))
					after, _ := s.members.Updates().State()
					require.Equal(t, revision, after, "selection changes must be checked separately from membership")
					// A different URL must not supply the group's measurement.
					s.history.StoreURLTestHistory(current.Tag(), &adapter.URLTestHistory{URL: "http://other.test/", Time: time.Now(), Delay: 99})
					partial := s.partialTestResult(round)
					ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
					defer cancel()
					result, err := s.URLTest(ctx)
					if tc.currentOK {
						require.NoError(t, err)
						history := s.history.LoadURLTestHistory(current.Tag(), s.options.URL)
						require.NotNil(t, history)
						require.Equal(t, map[string]uint16{"outer": history.Delay}, result)
						require.Equal(t, result, partial)
						require.NotEqualValues(t, 99, result["outer"])
					} else {
						require.Empty(t, result)
						require.Empty(t, partial)
						if ready {
							require.ErrorIs(t, err, errSmartAllTCPFailed)
						} else {
							require.ErrorIs(t, err, context.DeadlineExceeded)
						}
					}
					require.Nil(t, s.history.LoadURLTestObservation("outer", s.options.URL))
					require.Nil(t, s.history.LoadURLTestObservation("inner", s.options.URL))
					require.EqualValues(t, 2, previous.calls.Load())
					require.EqualValues(t, 2, current.calls.Load(), "read results without starting new probes during cleanup")
					s.mu.Lock()
					pending := s.pendingTests
					s.mu.Unlock()
					require.Zero(t, pending)
				})
			})
		}
	}
}

func TestSmartUnmeasuredSelectionWaitsForCleanupBeforeRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		previous := smartNode("previous", smartHealthyHTTP)
		previous.udpDial = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			<-release
			return nil, errors.New("offline")
		}
		// Unselected TCP-only nodes do not get background UDP/TCP probes.
		current := smartOfflineNode("current", "tcp")
		current.dial = smartHealthyHTTP
		s, inner := smartNestedResultFixture(t, previous, current)
		defer s.Close()
		round, _, err := s.startTest(false)
		require.NoError(t, err)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		<-round.ready
		require.True(t, inner.SelectOutbound(current.Tag()))
		result, err := s.testResult(round)
		require.Empty(t, result)
		require.ErrorIs(t, err, errSmartSelectionChanged)
		require.Empty(t, s.partialTestResult(round))
		ctx, cancel := context.WithCancel(context.Background())
		errorsCh := make(chan error, 1)
		go func() { _, err := s.URLTest(ctx); errorsCh <- err }()
		synctest.Wait()
		_, err = s.URLTest(context.Background())
		require.ErrorIs(t, err, adapter.ErrURLTestQueueFull, "retry waiters still consume admission capacity")
		require.Zero(t, current.calls.Load(), "do not overlap the old underlying work")
		cancel()
		require.ErrorIs(t, <-errorsCh, context.Canceled)
		ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		resultsCh := make(chan map[string]uint16, 1)
		go func() { result, err := s.URLTest(ctx); resultsCh <- result; errorsCh <- err }()
		synctest.Wait()
		require.Empty(t, errorsCh)
		require.Zero(t, current.calls.Load())
		unblock()
		require.NoError(t, <-errorsCh)
		require.Positive(t, (<-resultsCh)["outer"])
		require.EqualValues(t, 1, current.calls.Load())
		s.mu.Lock()
		pending := s.pendingTests
		starts := len(s.testStarts)
		s.mu.Unlock()
		require.Zero(t, pending)
		require.Equal(t, 2, starts, "retry uses the same rolling round budget")
	})
}
