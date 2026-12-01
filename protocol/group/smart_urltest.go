package group

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	groupmembers "github.com/sagernet/sing-box/common/group"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

func RegisterSmartURLTest(registry *outbound.Registry) {
	outbound.Register[option.SmartURLTestOutboundOptions](registry, C.TypeSmartURLTest, NewSmartURLTest)
}

var _ adapter.SmartURLTestGroup = (*SmartURLTest)(nil)

var (
	errSmartMembersChanged   = errors.New("smart-urltest: membership changed during test")
	errSmartSelectionChanged = errors.New("smart-urltest: selected node has no result in this test")
	errSmartAllTCPFailed     = errors.New("smart-urltest: all TCP probes failed")
)

type smartTestRound struct {
	finalized       bool
	published       int
	snapshot        *groupmembers.Snapshot
	partial         int // Number of successful TCP aliases collected so far.
	measurements    map[string]urltest.Result
	udpMeasurements map[string]urltest.UDPResult
	ready           chan struct{} // All observations have been published or rejected.
	done            chan struct{}
	err             error
}

type SmartURLTest struct {
	outbound.Adapter
	ctx                   context.Context
	cancel                context.CancelFunc
	probeCtx              context.Context
	stopProbes            context.CancelFunc
	stopWatch             func()
	members               *groupmembers.Members
	logger                log.ContextLogger
	history               *urltest.HistoryStorage
	options               option.SmartURLTestOutboundOptions
	tolerance             uint16
	cache                 smartDestinationCache
	dialSlots, probeSlots chan struct{}
	interruptGroup        *interrupt.Group
	wake                  chan struct{}
	scheduleChanged       chan struct{}
	mu                    sync.Mutex
	snapshot              *groupmembers.Snapshot
	best                  map[string]string
	round                 *smartTestRound
	lastTest              time.Time
	lastTestCompleted     time.Time
	completedTests        uint64
	testStarts            []time.Time
	pendingTests          int
	health                smartHealth
}

func NewSmartURLTest(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SmartURLTestOutboundOptions) (adapter.Outbound, error) {
	if err := groupmembers.ValidateBase(options.Outbounds, len(options.Import) > 0, options.EmptyFallback); err != nil {
		return nil, err
	}
	if options.URL == "" {
		options.URL = "https://www.gstatic.com/generate_204"
	}
	udpOptions := option.UDPTestOptions{}
	if options.UDPTest != nil {
		udpOptions = *options.UDPTest
	}
	udpOptions, udpErr := urltest.NormalizeUDPTest(udpOptions)
	if udpErr != nil {
		return nil, udpErr
	}
	options.UDPTest = &udpOptions
	link, err := url.Parse(options.URL)
	if err != nil || link.Hostname() == "" || (link.Scheme != "http" && link.Scheme != "https") {
		return nil, errors.New("smart-urltest: url must be an absolute HTTP(S) URL")
	}
	if options.Interval == 0 {
		options.Interval = badoption.Duration(5 * time.Minute)
	}
	if options.CacheTTL == 0 {
		options.CacheTTL = badoption.Duration(5 * time.Minute)
	}
	if options.DialTimeout == 0 {
		options.DialTimeout = badoption.Duration(5 * time.Second)
	}
	if options.FailureWindow == 0 {
		options.FailureWindow = badoption.Duration(time.Minute)
	}
	if options.UDPResponseTimeout == 0 {
		options.UDPResponseTimeout = badoption.Duration(5 * time.Second)
	}
	if options.UDPFailureWindow == 0 {
		options.UDPFailureWindow = badoption.Duration(time.Minute)
	}
	if options.MinTestInterval == 0 {
		options.MinTestInterval = badoption.Duration(30 * time.Second)
	}
	if options.RecoveryInterval == 0 {
		options.RecoveryInterval = badoption.Duration(30 * time.Second)
	}
	if options.MaxTestsPerMinute == 0 {
		options.MaxTestsPerMinute = 2
	}
	if options.MaxTestsPerMinute < 1 || options.MaxTestsPerMinute > 1000 {
		return nil, errors.New("smart-urltest: max_tests_per_minute must be between 1 and 1000")
	}
	if options.MaxPendingTests == 0 {
		options.MaxPendingTests = 16
	}
	if options.MaxPendingTests < 1 || options.MaxPendingTests > 1024 {
		return nil, errors.New("smart-urltest: max_pending_tests must be between 1 and 1024")
	}
	if options.CacheCapacity == 0 {
		options.CacheCapacity = 10000
	}
	if options.FailureThreshold == 0 {
		options.FailureThreshold = 5
	}
	if options.UDPMinSessions == 0 {
		options.UDPMinSessions = 10
	}
	if options.UDPFailureRatio == 0 {
		options.UDPFailureRatio = 0.8
	}
	if options.TestConcurrency == 0 {
		options.TestConcurrency = 10
	}
	if options.MaxConcurrentDials == 0 {
		options.MaxConcurrentDials = 64
	}
	for _, duration := range []time.Duration{time.Duration(options.Interval), time.Duration(options.CacheTTL), time.Duration(options.DialTimeout), time.Duration(options.FailureWindow), time.Duration(options.UDPResponseTimeout), time.Duration(options.UDPFailureWindow), time.Duration(options.MinTestInterval), time.Duration(options.RecoveryInterval)} {
		if duration < time.Millisecond {
			return nil, errors.New("smart-urltest: durations must be at least 1ms")
		}
	}
	if options.CacheCapacity < 1 || options.CacheCapacity > 1000000 || options.FailureThreshold < 1 || options.FailureThreshold > 100000 || options.UDPMinSessions < 1 || options.UDPMinSessions > 100000 || !(options.UDPFailureRatio > 0 && options.UDPFailureRatio <= 1) || options.TestConcurrency < 1 || options.TestConcurrency > 256 || options.MaxConcurrentDials < 1 || options.MaxConcurrentDials > 4096 {
		return nil, errors.New("smart-urltest: invalid capacity, concurrency or failure threshold")
	}
	members, err := groupmembers.New(ctx, tag, func() []string { return options.Outbounds }, options.Import, options.EmptyFallback)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	probeCtx, stopProbes := context.WithCancel(ctx)
	s := &SmartURLTest{
		Adapter: outbound.NewAdapter(C.TypeSmartURLTest, tag, []string{N.NetworkTCP, N.NetworkUDP}, groupmembers.Dependencies(options.Outbounds, options.Import, options.EmptyFallback)),
		ctx:     ctx, cancel: cancel, probeCtx: probeCtx, stopProbes: stopProbes, members: members, logger: logger, options: options,
		history: service.PtrFromContext[urltest.HistoryStorage](ctx), tolerance: 50,
		cache:     smartDestinationCache{capacity: options.CacheCapacity, ttl: time.Duration(options.CacheTTL)},
		dialSlots: make(chan struct{}, options.MaxConcurrentDials), probeSlots: make(chan struct{}, options.TestConcurrency),
		interruptGroup: interrupt.NewGroup(), wake: make(chan struct{}, 1), best: make(map[string]string),
		scheduleChanged: make(chan struct{}, 1),
	}
	if options.Tolerance != nil {
		s.tolerance = *options.Tolerance
	}
	s.health.init(s)
	return s, nil
}

func (s *SmartURLTest) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	switch stage {
	case adapter.StartStateStart:
		manager := service.FromContext[adapter.OutboundManager](s.ctx)
		for _, tag := range s.options.Outbounds {
			if _, found := manager.Outbound(tag); !found {
				return errors.New("smart-urltest: outbound not found: " + tag)
			}
		}
		if err := s.members.Validate(true); err != nil {
			return err
		}
		scope.Add(s.Close)
		if registry := service.PtrFromContext[adapter.OutboundCacheRegistry](s.ctx); registry != nil {
			unregister := registry.Register(s)
			scope.Add(func() error { unregister(); return nil })
		}
	case adapter.StartStateStarted:
		s.refresh()
		s.stopWatch = s.members.Watch(scope, func() { s.refresh(); s.requestTest() })
		go s.schedule()
		go s.health.run(s.ctx)
		s.requestTest()
	}
	return nil
}

func (s *SmartURLTest) Close() error {
	s.cancel()
	s.stopProbes()
	s.interruptGroup.Interrupt(true)
	s.cache.clear()
	return nil
}

// Retirement stops automatic work without terminating leased connections.
func (s *SmartURLTest) PauseUpdates() {
	s.stopProbes()
	if s.stopWatch != nil {
		s.stopWatch()
	}
}

func (s *SmartURLTest) ValidateImports(pending bool) error { return s.members.Validate(pending) }
func (s *SmartURLTest) OptionalImportDependency(tag string) bool {
	return s.members.OptionalImportDependency(tag)
}
func (s *SmartURLTest) ImportsSource(tag string) bool         { return s.members.ImportsSource(tag) }
func (s *SmartURLTest) All() []string                         { return slices.Clone(s.refresh().Tags) }
func (s *SmartURLTest) DynamicSelection()                     {}
func (s *SmartURLTest) TestURL() string                       { return s.options.URL }
func (s *SmartURLTest) UDPTestOptions() option.UDPTestOptions { return *s.options.UDPTest }
func (s *SmartURLTest) ClearCache()                           { s.cache.clear() }
func (s *SmartURLTest) AttachConnection(conn io.Closer) func() {
	return s.interruptGroup.Add(conn, true)
}
func (s *SmartURLTest) PerformUpdateCheck() {
	s.ranked(N.NetworkTCP)
	s.ranked(N.NetworkUDP)
	s.reschedule()
}
func (s *SmartURLTest) InterfaceUpdated(ctx context.Context) {
	if ctx.Err() == nil {
		s.ClearCache()
		s.requestTest()
	}
}
func (s *SmartURLTest) References() ([]string, []string) {
	var result []string
	for _, network := range []string{N.NetworkTCP, N.NetworkUDP} {
		if selected := s.Selected(network); selected != nil && !slices.Contains(result, selected.Tag()) {
			result = append(result, selected.Tag())
		}
	}
	return result, nil
}

func (s *SmartURLTest) refresh() *groupmembers.Snapshot {
	for {
		snapshot := s.members.Resolve()
		if s.members.Updates().Commit(snapshot.Revision, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.snapshot != snapshot {
				s.snapshot = snapshot
				clear(s.best)
				s.cache.clear()
			}
		}) {
			return snapshot
		}
	}
}

// Keep calls into other groups outside mu and the provider publication lock.
func (s *SmartURLTest) ranked(network string) (*groupmembers.Snapshot, []adapter.Outbound, string) {
	snapshot := s.refresh()
	// Resolve current leaves on every read. A child selector can switch without
	// changing membership; cached delays under child group tags would be stale.
	health := make(map[string]smartProbeHealth)
	var candidates []adapter.Outbound
	var tags []string
	for _, outbound := range snapshot.Outbounds {
		if slices.Contains(outbound.Network(), network) {
			observation := s.probeHealth(outbound, network)
			if observation.unavailable() {
				continue
			}
			candidates = append(candidates, outbound)
			tags = append(tags, outbound.Tag())
			health[outbound.Tag()] = observation
		}
	}
	s.mu.Lock()
	best := smartChooseHealthy(tags, health, s.best[network], s.tolerance)
	if s.snapshot == snapshot {
		s.best[network] = best
	}
	s.mu.Unlock()
	slices.SortStableFunc(candidates, func(a, b adapter.Outbound) int {
		return compareSmartHealth(health[a.Tag()], health[b.Tag()])
	})
	if best == "" && len(candidates) > 0 {
		best = candidates[0].Tag()
	}
	return snapshot, candidates, best
}

func (s *SmartURLTest) Selected(network string) adapter.Outbound {
	_, candidates, best := s.ranked(network)
	for _, candidate := range candidates {
		if candidate.Tag() == best {
			return candidate
		}
	}
	if len(candidates) > 0 {
		return candidates[0]
	}
	return nil
}

func (s *SmartURLTest) requestTest() {
	if s.probeCtx.Err() != nil {
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *SmartURLTest) URLTest(ctx context.Context) (map[string]uint16, error) {
	run, err := s.PrepareURLTest(ctx)
	if err != nil {
		return nil, err
	}
	return run()
}

func (s *SmartURLTest) urlTest(ctx context.Context) (map[string]uint16, error) {
	// A subscription or selection can change while an earlier round is running.
	// Retry once if the current members have no applicable result in that round.
	for attempt := 0; attempt < 2; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		round, err := s.waitTest(ctx)
		if err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				if partial := s.partialTestResult(round); len(partial) > 0 {
					return partial, nil
				}
			}
			return nil, ctx.Err()
		case <-s.probeCtx.Done():
			return nil, net.ErrClosed
		case <-round.ready:
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, ctx.Err()
			}
			result, err := s.testResult(round)
			if (errors.Is(err, errSmartMembersChanged) || errors.Is(err, errSmartSelectionChanged)) && attempt == 0 {
				// The old result can be ready while its underlying work still
				// owns the round. Wait before retrying against the current nodes.
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-s.probeCtx.Done():
					return nil, net.ErrClosed
				case <-round.done:
				}
				continue
			}
			return result, err
		}
	}
	return nil, errSmartMembersChanged
}

// Resolve outside mu and the membership publication barrier: a nested group's
// selection may need either lock. Selector changes do not advance membership.
func (s *SmartURLTest) testSelections(round *smartTestRound) map[string]string {
	selections := make(map[string]string)
	for _, outbound := range round.snapshot.Outbounds {
		if leaf, err := urltest.Resolve(outbound); err == nil {
			selections[outbound.Tag()] = leaf.Tag()
		}
	}
	return selections
}

// Call under mu. Only measurements of the currently selected leaves can be
// returned under group names, including leaves measured while unselected.
func (s *SmartURLTest) testResultsLocked(round *smartTestRound, selections map[string]string) (map[string]uint16, bool) {
	results := make(map[string]uint16)
	missing := false
	for tag, leaf := range selections {
		observation, found := round.measurements[leaf]
		if !found {
			missing = true
		} else if observation.Outbound == leaf && observation.Err == nil {
			results[tag] = observation.Delay
		}
	}
	return results, missing
}

// A finished observation can outlive its membership or selected chain while
// cleanup is pending. Revalidate both without republishing a final result.
func (s *SmartURLTest) testResult(round *smartTestRound) (result map[string]uint16, err error) {
	selections := s.testSelections(round)
	err = errSmartMembersChanged
	s.members.Updates().Commit(round.snapshot.Revision, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.probeCtx.Err() != nil {
			err = net.ErrClosed
			return
		}
		if round.err != nil && !errors.Is(round.err, errSmartAllTCPFailed) {
			err = round.err
			return
		}
		var missing bool
		result, missing = s.testResultsLocked(round, selections)
		err = nil
		if len(result) == 0 {
			result = nil
			if missing {
				err = errSmartSelectionChanged
			} else {
				err = errSmartAllTCPFailed
			}
		}
	})
	return
}

func (s *SmartURLTest) partialTestResult(round *smartTestRound) (result map[string]uint16) {
	selections := s.testSelections(round)
	s.members.Updates().Commit(round.snapshot.Revision, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.probeCtx.Err() != nil {
			return
		}
		current, _ := s.testResultsLocked(round, selections)
		if len(current) == 0 {
			return
		}
		if !round.finalized {
			if s.round != round {
				return
			}
			round.published = round.partial
			s.storeTestLocked(round)
		}
		result = current
	})
	return
}

// Call under mu and the membership publication barrier.
func (s *SmartURLTest) storeTestLocked(round *smartTestRound) {
	for _, observation := range round.measurements {
		observation.Store(s.history)
	}
	for _, observation := range round.udpMeasurements {
		observation.Store(s.history)
	}
}

// Publish only measured leaves. Ranking is derived from current selections and
// this group's URL when read, rather than storing a second set of group delays.
func (s *SmartURLTest) publishTest(round *smartTestRound, results map[string]uint16, final bool) bool {
	snapshot := round.snapshot
	committed := false
	s.members.Updates().Commit(snapshot.Revision, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.probeCtx.Err() != nil || s.round != round || round.finalized || (!final && len(results) < round.published) {
			return
		}
		round.finalized = final
		round.published = len(results)
		s.storeTestLocked(round)
		committed = true
	})
	return committed
}

func (s *SmartURLTest) runTest(snapshot *groupmembers.Snapshot, round *smartTestRound) {
	type job struct {
		outbound adapter.Outbound
		aliases  []string // TCP result names, separate from the probed leaf.
		testTCP  bool
	}
	jobs := make([]job, 0, len(snapshot.Outbounds))
	indices := make(map[string]int)
	add := func(leaf adapter.Outbound, testTCP bool) int {
		if index, found := indices[leaf.Tag()]; found {
			jobs[index].testTCP = jobs[index].testTCP || testTCP
			return index
		}
		index := len(jobs)
		indices[leaf.Tag()] = index
		jobs = append(jobs, job{outbound: leaf, testTCP: testTCP})
		return index
	}
	// Panel/group delays still describe the TCP-selected leaf at this group's URL.
	for _, outbound := range snapshot.Outbounds {
		if leaf, err := urltest.Resolve(outbound); err == nil {
			index := add(leaf, true)
			jobs[index].aliases = append(jobs[index].aliases, outbound.Tag())
		}
	}
	// Probe every reachable candidate, including unselected nested members and
	// UDP-only leaves. Do not confuse an HTTP test failure with UDP failure.
	manager := service.FromContext[adapter.OutboundManager](s.ctx)
	seen := make(map[string]bool)
	var walk func(adapter.Outbound)
	walk = func(outbound adapter.Outbound) {
		if outbound == nil || seen[outbound.Tag()] {
			return
		}
		seen[outbound.Tag()] = true
		if group, ok := adapter.OutboundGroupFor(outbound); ok {
			// Selected objects also cover private/test group implementations
			// whose members are not directly addressable by this manager.
			walk(group.Selected(N.NetworkTCP))
			walk(group.Selected(N.NetworkUDP))
			if manager != nil {
				for _, tag := range group.All() {
					if member, found := manager.Outbound(tag); found {
						walk(member)
					}
				}
			}
			return
		}
		// Include disabled, unselected leaves for the shared UDP skip check and
		// log, without expanding the existing TCP test candidate set.
		add(outbound, slices.Contains(outbound.Network(), N.NetworkUDP))
	}
	for _, outbound := range snapshot.Outbounds {
		walk(outbound)
	}
	type measurement struct {
		index  int
		result urltest.Result
		udp    *urltest.UDPResult
	}
	// Queue HTTP work before UDP work. Slow UDP probes must neither delay
	// publishing completed HTTP results nor occupy every worker before the
	// remaining members have had their TCP latency measured.
	type task struct {
		index int
		udp   bool
	}
	var tasks []task
	for index, job := range jobs {
		if job.testTCP && slices.Contains(job.outbound.Network(), N.NetworkTCP) {
			tasks = append(tasks, task{index: index})
		}
	}
	tcpPending := len(tasks)
	for index := range jobs {
		tasks = append(tasks, task{index: index, udp: true})
	}
	completed := make(chan measurement, len(tasks))
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(len(tasks), s.options.TestConcurrency) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				index := int(next.Add(1)) - 1
				if index >= len(tasks) || s.probeCtx.Err() != nil {
					return
				}
				work := tasks[index]
				if work.udp {
					// The shared probe checks capability and logs explicit skips.
					udp := urltest.UDPTestWithResult(s.probeCtx, *s.options.UDPTest, jobs[work.index].outbound)
					completed <- measurement{index: work.index, udp: &udp}
				} else {
					completed <- measurement{index: work.index, result: s.probe(jobs[work.index].outbound)}
				}
			}
		}()
	}
	go func() { workers.Wait(); close(completed) }()
	results := make(map[string]uint16)
	var pending []<-chan struct{}
	for item := range completed {
		s.mu.Lock()
		leafTag := jobs[item.index].outbound.Tag()
		if item.udp != nil {
			round.udpMeasurements[leafTag] = *item.udp
			if item.udp.Finished != nil {
				pending = append(pending, item.udp.Finished)
			}
		} else {
			tcpPending--
			round.measurements[leafTag] = item.result
			if item.result.Finished != nil {
				pending = append(pending, item.result.Finished)
			}
			for _, tag := range jobs[item.index].aliases {
				if item.result.Outbound != "" && item.result.Err == nil {
					results[tag] = item.result.Delay
				}
			}
			round.partial = len(results)
		}
		s.mu.Unlock()
		if item.udp == nil && tcpPending == 0 {
			s.publishTest(round, results, false)
		}
	}
	committed := s.publishTest(round, results, true)
	s.mu.Lock()
	if s.probeCtx.Err() != nil {
		round.err = net.ErrClosed
	} else if !committed {
		round.err = errSmartMembersChanged
		s.requestTest()
	} else if len(results) == 0 {
		round.err = errSmartAllTCPFailed
	}
	close(round.ready)
	s.mu.Unlock()
	// Publish deadlines as failures promptly, but retain ownership of the round
	// until its actual work exits. A stalled dialer must not accumulate another
	// batch on each recovery tick. Shutdown still releases the scheduler.
waitPending:
	for _, finished := range pending {
		select {
		case <-s.probeCtx.Done():
			break waitPending
		case <-finished:
		}
	}
	s.mu.Lock()
	s.lastTestCompleted = time.Now()
	s.completedTests++
	s.round = nil
	close(round.done)
	s.mu.Unlock()
	s.reschedule()
}

func (s *SmartURLTest) probe(outbound adapter.Outbound) urltest.Result {
	ctx, cancel := context.WithTimeout(adapter.ContextWithURLTest(s.probeCtx), C.TCPTimeout)
	defer cancel()
	failure := urltest.Result{URL: urltest.NormalizeURL(s.options.URL), Started: time.Now(), Via: outbound.Tag()}
	if _, group := adapter.OutboundGroupFor(outbound); !group {
		failure.Outbound = outbound.Tag()
	}
	// Keep capacity until the actual operation exits, even if it ignores cancellation.
	select {
	case s.probeSlots <- struct{}{}:
	case <-ctx.Done():
		// Local capacity exhaustion is not an observation about this node.
		failure.Outbound = ""
		failure.Err = errSmartDialCapacity
		return failure
	}
	done := make(chan urltest.Result, 1)
	finished := make(chan struct{})
	failure.Finished = finished
	go func() {
		defer close(finished)
		result := urltest.URLTestWithResult(ctx, s.options.URL, outbound)
		<-s.probeSlots
		result.Finished = finished
		done <- result
	}()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		failure.Err = ctx.Err()
		return failure
	}
}
