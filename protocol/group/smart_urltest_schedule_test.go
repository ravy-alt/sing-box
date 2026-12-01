package group

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func smartOfflineNode(tag string, networks ...string) *smartTestOutbound {
	node := smartNode(tag, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, errors.New("offline")
	})
	node.Adapter = outbound.NewAdapter("test", tag, networks, nil)
	return node
}

// An in-memory HTTP response keeps recovery tests independent of real time,
// the host network and external DNS while exercising the actual probe path.
func smartHealthyHTTP(context.Context, string, M.Socksaddr) (net.Conn, error) {
	client, server := net.Pipe()
	go func() {
		defer server.Close()
		if _, err := http.ReadRequest(bufio.NewReader(server)); err == nil {
			io.WriteString(server, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
		}
	}()
	return client, nil
}

func TestSmartRecoveryOptions(t *testing.T) {
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, smartOfflineNode("node", "tcp"))
	require.Equal(t, 30*time.Second, time.Duration(s.options.RecoveryInterval))
	require.Equal(t, 2, s.options.MaxTestsPerMinute)
	require.Equal(t, 16, s.options.MaxPendingTests)
	for _, options := range []option.SmartURLTestOutboundOptions{
		{RecoveryInterval: -1}, {MaxTestsPerMinute: -1}, {MaxTestsPerMinute: 1001},
		{MaxPendingTests: -1}, {MaxPendingTests: 1025},
	} {
		options.Outbounds = []string{"node"}
		_, err := NewSmartURLTest(context.Background(), nil, logger.NOP(), "smart", options)
		require.Error(t, err)
	}
}

func TestSmartAllFailedRejectsTrafficWithoutDialsOrWake(t *testing.T) {
	var nodes []adapter.Outbound
	for _, name := range []string{"a", "b", "c", "d"} {
		nodes = append(nodes, smartOfflineNode(name, "tcp", "udp"))
	}
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, nodes...)
	for _, network := range []string{"tcp", "udp"} {
		key := smartCacheKey{"target.test", network}
		_, generation, _ := s.cache.get(key, time.Now())
		s.cache.put(key, "a", generation, time.Now())
	}
	_, err := s.URLTest(context.Background())
	require.Error(t, err)
	require.True(t, s.needsRecovery(s.refresh()))
	destination := M.ParseSocksaddr("target.test:53")
	for range 100 {
		for _, network := range []string{"tcp", "udp"} {
			require.Nil(t, s.Selected(network))
			_, err = s.DialContext(context.Background(), network, destination)
			require.Error(t, err)
		}
		_, err = s.ListenPacket(context.Background(), destination)
		require.Error(t, err)
	}
	for _, node := range nodes {
		require.EqualValues(t, 2, node.(*smartTestOutbound).calls.Load(), "only one TCP and UDP health probe per node")
	}
	require.Empty(t, s.wake, "failed business traffic must not request additional rounds")
	require.Empty(t, s.health.failures)
}

func TestSmartRecoveryUsesRollingMinuteBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := smartOfflineNode("node", "tcp")
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{
			Interval: badoption.Duration(time.Hour), MinTestInterval: badoption.Duration(time.Second),
			RecoveryInterval: badoption.Duration(10 * time.Second), MaxTestsPerMinute: 2,
		}, node)
		defer s.Close()
		go s.schedule()
		synctest.Wait()
		require.EqualValues(t, 1, node.calls.Load())
		for range 1000 {
			s.recordFailure(context.Background(), errors.New("existing connection failed"))
		}
		time.Sleep(9 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, node.calls.Load(), "failure bursts cannot shorten recovery cooldown")
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, node.calls.Load())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := s.URLTest(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded, "explicit full rounds also obey the rolling cap")
		time.Sleep(49 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 3, node.calls.Load(), "first start expires exactly at 60 seconds")
		time.Sleep(9 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 3, node.calls.Load())
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 4, node.calls.Load())
	})
}

func TestSmartRecoveryWaitsForTimedOutUnderlyingWork(t *testing.T) {
	for _, network := range []string{"tcp", "udp"} {
		t.Run(network, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				unblock := make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(unblock) })
				node := smartOfflineNode("node", network)
				var calls atomic.Int32
				dial := func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					if calls.Add(1) == 1 {
						<-unblock // Deliberately ignore the timeout.
					}
					return nil, errors.New("offline")
				}
				node.dial, node.udpDial = dial, dial
				s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{Interval: badoption.Duration(time.Hour)}, node)
				defer s.Close()
				go s.schedule()
				synctest.Wait()
				time.Sleep(2 * time.Minute)
				synctest.Wait()
				require.EqualValues(t, 1, calls.Load(), "timeout must not allow another underlying round")
				require.Nil(t, s.Selected(network), "timeout is published even while waiting for cleanup")
				for range 100 {
					s.requestTest()
				}
				synctest.Wait()
				require.EqualValues(t, 1, calls.Load())
				once.Do(func() { close(unblock) })
				synctest.Wait()
				time.Sleep(29 * time.Second)
				synctest.Wait()
				require.EqualValues(t, 1, calls.Load(), "recovery interval starts after actual completion")
				time.Sleep(time.Second)
				synctest.Wait()
				require.EqualValues(t, 2, calls.Load())
			})
		})
	}
}

func TestSmartRecoveryReturnsToNormalInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var online atomic.Bool
		node := smartOfflineNode("node", "tcp")
		failure := node.dial
		node.dial = func(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
			if online.Load() {
				return smartHealthyHTTP(ctx, network, dst)
			}
			return failure(ctx, network, dst)
		}
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{URL: "http://probe.test/"}, node)
		defer s.Close()
		go s.schedule()
		synctest.Wait()
		require.True(t, s.needsRecovery(s.refresh()))
		online.Store(true)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.False(t, s.needsRecovery(s.refresh()), "unsupported UDP is not an outage")
		require.Equal(t, node, s.Selected("tcp"))
		require.EqualValues(t, 2, node.calls.Load())
		time.Sleep(5*time.Minute - time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, node.calls.Load())
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 3, node.calls.Load())
	})
}

func TestSmartRecoveryResolvesCurrentNestedSelection(t *testing.T) {
	dead, unknown := smartOfflineNode("dead", "tcp", "udp"), smartNode("new", smartHealthyHTTP)
	child := &historyTestGroup{smartNode("child", nil), dead, ""}
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, child)
	recordSmartProbe(s, dead.Tag(), 0, 0)
	require.True(t, s.needsRecovery(s.refresh()))
	require.Nil(t, s.Selected("tcp"))
	require.Nil(t, s.Selected("udp"))
	child.selected = unknown
	require.False(t, s.needsRecovery(s.refresh()), "new unmeasured leaf must not inherit the old selection's outage")
	require.Equal(t, child, s.Selected("tcp"))
	require.Equal(t, child, s.Selected("udp"))
	recordSmartProbe(s, unknown.Tag(), 0, 20)
	require.Nil(t, s.Selected("tcp"))
	require.Equal(t, child, s.Selected("udp"), "HTTP failure must not block working UDP")
	recordSmartProbe(s, unknown.Tag(), 20, 0)
	require.Equal(t, child, s.Selected("tcp"), "UDP failure must not block working TCP")
	require.Nil(t, s.Selected("udp"))
}

func TestSmartRecoveryRespectsOtherIntervals(t *testing.T) {
	for _, tc := range []struct {
		name     string
		options  option.SmartURLTestOutboundOptions
		interval time.Duration
	}{
		{"minimum spacing wins", option.SmartURLTestOutboundOptions{MinTestInterval: badoption.Duration(90 * time.Second)}, 90 * time.Second},
		{"rolling cap wins", option.SmartURLTestOutboundOptions{MaxTestsPerMinute: 1}, time.Minute},
		{"preserve shorter interval", option.SmartURLTestOutboundOptions{Interval: badoption.Duration(10 * time.Second), MinTestInterval: badoption.Duration(time.Second)}, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				node := smartOfflineNode("node", "tcp")
				s, _ := smartFixture(t, tc.options, node)
				defer s.Close()
				go s.schedule()
				synctest.Wait()
				time.Sleep(tc.interval - time.Second)
				synctest.Wait()
				require.EqualValues(t, 1, node.calls.Load())
				time.Sleep(time.Second)
				synctest.Wait()
				require.EqualValues(t, 2, node.calls.Load())
			})
		})
	}
}

func TestSmartConcurrentFullRoundsShareBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		defer once.Do(func() { close(release) })
		node := smartOfflineNode("node", "tcp")
		node.dial = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			<-release
			return nil, errors.New("offline")
		}
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{MaxTestsPerMinute: 1, MaxPendingTests: 100}, node)
		defer s.Close()
		results := make(chan error, 100)
		for range cap(results) {
			go func() { _, err := s.URLTest(context.Background()); results <- err }()
		}
		synctest.Wait()
		require.EqualValues(t, 1, node.calls.Load())
		once.Do(func() { close(release) })
		synctest.Wait()
		for range cap(results) {
			require.Error(t, <-results)
		}
		s.mu.Lock()
		require.Len(t, s.testStarts, 1)
		s.mu.Unlock()
	})
}

func TestSmartRecoveryImportUpdatePreservesBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dead, fresh := smartOfflineNode("dead", "tcp"), smartOfflineNode("fresh", "tcp")
		source := &historyTestGroup{smartNode("source", nil), dead, ""}
		s, manager := smartFixture(t, option.SmartURLTestOutboundOptions{
			Import: []option.GroupImport{{Group: "source"}}, MaxTestsPerMinute: 1,
		}, source)
		defer s.Close()
		manager.set(dead)
		manager.set(fresh)
		s.members.Updates().Notify()
		_, err := s.URLTest(context.Background())
		require.Error(t, err)
		require.Nil(t, s.Selected("tcp"))
		source.selected = fresh
		s.members.Updates().Notify()
		require.Equal(t, fresh, s.Selected("tcp"), "new members must not be blocked by old failures")
		require.False(t, s.needsRecovery(s.refresh()))
		round, wait, err := s.startTest(true)
		require.NoError(t, err)
		require.Nil(t, round)
		require.Equal(t, time.Minute, wait, "membership updates cannot reset the group's budget")
	})
}

func TestSmartCancelledRoundDoesNotMarkNodesDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := smartOfflineNode("node", "tcp", "udp")
		node.dial = func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		node.udpDial = node.dial
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, node)
		defer s.Close()
		round, _, err := s.startTest(true)
		require.NoError(t, err)
		synctest.Wait()
		s.PauseUpdates()
		<-round.done
		require.Nil(t, s.history.LoadURLTestObservation(node.Tag(), s.options.URL))
		require.Nil(t, s.history.LoadUDPHistory(node.Tag(), *s.options.UDPTest))
		require.False(t, s.needsRecovery(s.refresh()))
	})
}

func TestSmartPanelObservationsAdjustRecoverySchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := smartOfflineNode("node", "tcp")
		node.dial = smartHealthyHTTP
		s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{URL: "http://probe.test/"}, node)
		defer s.Close()
		go s.schedule()
		synctest.Wait()
		time.Sleep(time.Second)
		// The panel's independent TCP probe uses this same URL and updates
		// ranking. Its failure must also shorten the periodic timer.
		recordSmartProbe(s, node.Tag(), 0, 0)
		s.PerformUpdateCheck()
		synctest.Wait()
		time.Sleep(28 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, node.calls.Load())
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, node.calls.Load())
		require.False(t, s.needsRecovery(s.refresh()))
	})
}
