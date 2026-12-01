package group

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	groupmembers "github.com/sagernet/sing-box/common/group"
	"github.com/sagernet/sing-box/common/urltest"
	N "github.com/sagernet/sing/common/network"
)

// Derive availability from current leaves, not group names or a latched flag:
// selector changes and newly imported members must remain immediately usable.
// An unknown observation or unsupported network is not a failed health test.
func (s *SmartURLTest) needsRecovery(snapshot *groupmembers.Snapshot) bool {
	for _, network := range []string{N.NetworkTCP, N.NetworkUDP} {
		available, failed := false, false
		for _, outbound := range snapshot.Outbounds {
			if !slices.Contains(outbound.Network(), network) {
				continue
			}
			health := s.probeHealth(outbound, network)
			if !health.unavailable() {
				available = true
				break
			}
			if network == N.NetworkTCP {
				failed = failed || (health.tcpKnown && health.tcp == 0)
			} else {
				failed = failed || (health.udpKnown && health.udp == 0)
			}
		}
		if failed && !available {
			return true
		}
	}
	return false
}

func (s *SmartURLTest) periodicInterval(recovery bool) time.Duration {
	interval := time.Duration(s.options.Interval)
	if recovery {
		interval = min(interval, time.Duration(s.options.RecoveryInterval))
	}
	return interval
}

func (s *SmartURLTest) nextPeriodicDelay() time.Duration {
	_, recovery := s.lockTestState(true)
	defer s.mu.Unlock()
	return max(0, time.Until(s.lastTestCompleted.Add(s.periodicInterval(recovery))))
}

// Return with mu held. Reading nested groups must happen without this lock,
// but a round completing during that read invalidates the recovery decision.
// Use a counter because multiple completions can share the same clock value.
func (s *SmartURLTest) lockTestState(automatic bool) (*groupmembers.Snapshot, bool) {
	for {
		s.mu.Lock()
		completed := s.completedTests
		s.mu.Unlock()
		snapshot := s.refresh()
		recovery := automatic && s.needsRecovery(snapshot)
		s.mu.Lock()
		if !automatic || completed == s.completedTests {
			return snapshot, recovery
		}
		s.mu.Unlock()
	}
}

func (s *SmartURLTest) reschedule() {
	select {
	case s.scheduleChanged <- struct{}{}:
	default:
	}
}

func (s *SmartURLTest) schedule() {
	timer := time.NewTimer(0)
	defer timer.Stop()
	requested := false
	for {
		select {
		case <-s.probeCtx.Done():
			return
		case <-timer.C:
			requested = true
		case <-s.wake:
			requested = true
		case <-s.scheduleChanged:
			// Full rounds and independent API observations can change recovery
			// cadence. Do not discard a request already waiting for its budget.
		}
		if !requested {
			timer.Reset(s.nextPeriodicDelay())
			continue
		}
		round, wait, err := s.startTest(true)
		if err != nil {
			return
		}
		if wait > 0 {
			timer.Reset(wait)
			continue
		}
		requested = false
		select {
		case <-s.probeCtx.Done():
			return
		case <-round.done:
		}
		if round.err != nil {
			s.logger.DebugContext(s.probeCtx, "automatic URL test: ", round.err)
		}
		timer.Reset(s.nextPeriodicDelay())
	}
}

// Called under mu. Keep only one rolling minute of round starts. Joining an
// active round consumes no budget; all sources of full rounds share this cap.
func (s *SmartURLTest) testWaitLocked(now time.Time, automatic, recovery bool) time.Duration {
	first := 0
	for first < len(s.testStarts) && !s.testStarts[first].After(now.Add(-time.Minute)) {
		first++
	}
	s.testStarts = s.testStarts[:copy(s.testStarts, s.testStarts[first:])]
	var next time.Time
	if len(s.testStarts) >= s.options.MaxTestsPerMinute {
		next = s.testStarts[0].Add(time.Minute)
	}
	if automatic {
		next = laterSmartTest(next, s.lastTest.Add(time.Duration(s.options.MinTestInterval)))
		if recovery {
			next = laterSmartTest(next, s.lastTestCompleted.Add(s.periodicInterval(true)))
		}
	}
	return max(0, next.Sub(now))
}

func laterSmartTest(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

// Cooldown, rolling budget and round creation share one lock. All callers join
// an in-progress round, including its UDP stage and timed-out underlying work.
func (s *SmartURLTest) startTest(automatic bool) (*smartTestRound, time.Duration, error) {
	snapshot, recovery := s.lockTestState(automatic)
	defer s.mu.Unlock()
	if s.probeCtx.Err() != nil {
		return nil, 0, net.ErrClosed
	}
	if s.round != nil {
		return s.round, 0, nil
	}
	now := time.Now()
	if wait := s.testWaitLocked(now, automatic, recovery); wait > 0 {
		return nil, wait, nil
	}
	select {
	case <-s.wake:
	default:
	}
	round := &smartTestRound{ready: make(chan struct{}), done: make(chan struct{}), snapshot: snapshot, measurements: make(map[string]urltest.Result), udpMeasurements: make(map[string]urltest.UDPResult)}
	s.round = round
	s.lastTest = now
	s.testStarts = append(s.testStarts, now)
	s.logger.DebugContext(s.probeCtx, "health test started (recovery=", recovery, ", rounds in last minute=", len(s.testStarts), "/", s.options.MaxTestsPerMinute, ")")
	go s.runTest(snapshot, round)
	return round, 0, nil
}

func (s *SmartURLTest) waitTest(ctx context.Context) (*smartTestRound, error) {
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		round, wait, err := s.startTest(false)
		if err != nil || round != nil {
			return round, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-s.probeCtx.Done():
			timer.Stop()
			return nil, net.ErrClosed
		case <-timer.C:
		}
	}
}

// Bound both callers waiting for rate-limit allowance and those joining an
// active round. Admission never waits or allocates a timer/background worker.
func (s *SmartURLTest) PrepareURLTest(ctx context.Context) (func() (map[string]uint16, error), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.probeCtx.Err() != nil {
		return nil, net.ErrClosed
	}
	if s.pendingTests >= s.options.MaxPendingTests {
		return nil, fmt.Errorf("smart-urltest %q: %w (limit=%d); retry after pending requests finish", s.Tag(), adapter.ErrURLTestQueueFull, s.options.MaxPendingTests)
	}
	s.pendingTests++
	return sync.OnceValues(func() (map[string]uint16, error) {
		defer func() {
			s.mu.Lock()
			s.pendingTests--
			s.mu.Unlock()
		}()
		return s.urlTest(ctx)
	}), nil
}
