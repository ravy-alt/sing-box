package outbound

import (
	"context"
	"net"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/bufio/deadline"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

// A host multiplexing outbound may itself dial through a provider. Retire its
// entire client on a membership change: closing only idle sockets can let a
// busy shared session admit new streams forever. Active streams own leases.
type generationOutbound struct {
	adapter.Outbound
	ctx     context.Context
	logger  log.ContextLogger
	updates *adapter.GroupUpdates
	factory func(context.Context) (adapter.Outbound, error)
	mu      sync.Mutex
	stages  []adapter.StartStage
	current *outboundGeneration
	live    map[*outboundGeneration]bool
	closed  bool
	stop    chan struct{}
	keep    bool
}
type outboundGeneration struct {
	outbound adapter.Outbound
	scope    *adapter.Scope
	revision uint64
	users    int
}

func newGenerationOutbound(ctx context.Context, logger log.ContextLogger, updates *adapter.GroupUpdates, initial adapter.Outbound, factory func(context.Context) (adapter.Outbound, error)) *generationOutbound {
	revision, _ := updates.State()
	g := &outboundGeneration{outbound: initial, scope: adapter.NewScope(ctx, logger), revision: revision}
	return &generationOutbound{Outbound: initial, ctx: ctx, logger: logger, updates: updates, factory: factory, current: g, live: map[*outboundGeneration]bool{g: true}, keep: true, stop: make(chan struct{})}
}
func closeOutboundGeneration(g *outboundGeneration) {
	if g != nil {
		_ = g.scope.Close()
	}
}
func (o *generationOutbound) retireLocked() *outboundGeneration {
	g := o.current
	o.current = nil
	if g != nil && g.users == 0 {
		delete(o.live, g)
		return g
	}
	return nil
}
func (o *generationOutbound) acquire() (*outboundGeneration, error) {
	revision, _ := o.updates.State()
	o.mu.Lock()
	var stale *outboundGeneration
	defer func() { o.mu.Unlock(); closeOutboundGeneration(stale) }()
	if o.closed {
		return nil, net.ErrClosed
	}
	if o.current != nil && o.current.revision < revision {
		stale = o.retireLocked()
	}
	g := o.current
	if g == nil {
		g = &outboundGeneration{scope: adapter.NewScope(o.ctx, o.logger), revision: revision}
		native, err := o.factory(g.scope.Context())
		if err != nil {
			closeOutboundGeneration(g)
			return nil, err
		}
		g.outbound = native
		for _, stage := range o.stages {
			if lifecycle, ok := native.(adapter.Lifecycle); ok {
				if err = lifecycle.Start(stage, g.scope); err != nil {
					closeOutboundGeneration(g)
					return nil, err
				}
			}
		}
		if keeper, ok := native.(adapter.IdleConnectionKeeper); ok {
			keeper.SetKeepIdleConnections(o.keep)
		}
		o.current = g
		o.live[g] = true
	}
	g.users++
	return g, nil
}
func (o *generationOutbound) release(g *outboundGeneration) {
	o.mu.Lock()
	g.users--
	closeNow := g.users == 0 && g != o.current && o.live[g]
	if closeNow {
		delete(o.live, g)
	}
	o.mu.Unlock()
	// Stream Close can run on the protocol's own worker. Avoid joining it here.
	if closeNow {
		go closeOutboundGeneration(g)
	}
}
func (o *generationOutbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	g, err := o.acquire()
	if err != nil {
		return err
	}
	defer o.release(g)
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return net.ErrClosed
	}
	if lifecycle, ok := g.outbound.(adapter.Lifecycle); ok {
		err = lifecycle.Start(stage, g.scope)
	}
	if err == nil {
		o.stages = append(o.stages, stage)
	}
	o.mu.Unlock()
	if stage == adapter.StartStateInitialize {
		scope.Add(o.Close)
	}
	if err == nil && stage == adapter.StartStateStarted {
		go func() {
			for {
				revision, changed := o.updates.State()
				o.mu.Lock()
				var stale *outboundGeneration
				if o.closed {
					o.mu.Unlock()
					return
				}
				if o.current != nil && o.current.revision < revision {
					stale = o.retireLocked()
				}
				o.mu.Unlock()
				closeOutboundGeneration(stale)
				select {
				case <-scope.Context().Done():
					return
				case <-o.stop:
					return
				case <-changed:
				}
			}
		}()
	}
	return err
}
func (o *generationOutbound) Close() error {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	o.closed = true
	close(o.stop)
	o.current = nil
	live := o.live
	o.live = make(map[*outboundGeneration]bool)
	o.mu.Unlock()
	for g := range live {
		closeOutboundGeneration(g)
	}
	return nil
}
func (o *generationOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	g, err := o.acquire()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(g.scope.Context(), cancel)
	release := func() { stop(); cancel(); o.release(g) }
	conn, err := g.outbound.DialContext(ctx, network, destination)
	if err == nil && g.scope.Context().Err() != nil {
		err = net.ErrClosed
	}
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		release()
		return nil, err
	}
	return &generationConn{Conn: conn, release: release}, nil
}
func (o *generationOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	g, err := o.acquire()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(g.scope.Context(), cancel)
	release := func() { stop(); cancel(); o.release(g) }
	conn, err := g.outbound.ListenPacket(ctx, destination)
	if err == nil && g.scope.Context().Err() != nil {
		err = net.ErrClosed
	}
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		release()
		return nil, err
	}
	return &generationPacketConn{NetPacketConn: bufio.NewPacketConn(conn), release: release}, nil
}
func (o *generationOutbound) MultiplexEnabled() bool           { return true }
func (o *generationOutbound) References() ([]string, []string) { return o.Dependencies(), nil }
func (o *generationOutbound) WithOutboundForInspection(ctx context.Context, inspect adapter.OutboundInspectionFunc) {
	// Metadata does not require creating a new pool or starting a client.
	inspect(ctx, o.Outbound, service.FromContext[adapter.OutboundManager](o.ctx))
}
func (o *generationOutbound) SetKeepIdleConnections(keep bool) {
	o.mu.Lock()
	o.keep = keep
	for g := range o.live {
		if keeper, ok := g.outbound.(adapter.IdleConnectionKeeper); ok {
			keeper.SetKeepIdleConnections(keep)
		}
	}
	o.mu.Unlock()
}
func (o *generationOutbound) CloseIdleConnections() {
	o.mu.Lock()
	stale := o.retireLocked()
	o.mu.Unlock()
	closeOutboundGeneration(stale)
}
func (o *generationOutbound) InterfaceUpdated(ctx context.Context) {
	o.mu.Lock()
	nodes := make([]adapter.Outbound, 0, len(o.live))
	for g := range o.live {
		nodes = append(nodes, g.outbound)
	}
	o.mu.Unlock()
	for _, node := range nodes {
		if listener, ok := node.(adapter.InterfaceUpdateListener); ok {
			listener.InterfaceUpdated(ctx)
		}
	}
}

// Opaque wrappers preserve buffer and half-close contracts without exposing an
// Upstream method that could bypass the generation release.
type generationConn struct {
	net.Conn
	once     sync.Once
	release  func()
	closeErr error
}

func (c *generationConn) Close() error {
	c.once.Do(func() { c.closeErr = c.Conn.Close(); c.release() })
	return c.closeErr
}
func (c *generationConn) NeedHandshakeForRead() bool  { return N.NeedHandshakeForRead(c.Conn) }
func (c *generationConn) NeedHandshakeForWrite() bool { return N.NeedHandshakeForWrite(c.Conn) }
func (c *generationConn) NeedAdditionalReadDeadline() bool {
	return deadline.NeedAdditionalReadDeadline(c.Conn)
}
func (c *generationConn) CloseRead() error { return N.CloseRead(c.Conn) }
func (c *generationConn) CloseWrite() error {
	writer, _ := N.UnwrapCountWriter(c.Conn, nil)
	if duplex, ok := N.UnwrapWriter(writer).(N.WriteCloser); ok {
		return duplex.CloseWrite()
	}
	return c.Close()
}

type generationPacketConn struct {
	N.NetPacketConn
	once     sync.Once
	release  func()
	closeErr error
}

func (c *generationPacketConn) Close() error {
	c.once.Do(func() { c.closeErr = c.NetPacketConn.Close(); c.release() })
	return c.closeErr
}
func (c *generationPacketConn) NeedHandshakeForRead() bool {
	return N.NeedHandshakeForReadAny(c.NetPacketConn)
}
func (c *generationPacketConn) NeedHandshakeForWrite() bool {
	return N.NeedHandshakeForWriteAny(c.NetPacketConn)
}
func (c *generationPacketConn) NeedAdditionalReadDeadline() bool {
	return deadline.NeedAdditionalReadDeadline(c.NetPacketConn)
}
func (c *generationPacketConn) FrontHeadroom() int { return N.CalculateFrontHeadroom(c.NetPacketConn) }
func (c *generationPacketConn) RearHeadroom() int  { return N.CalculateRearHeadroom(c.NetPacketConn) }
func (c *generationPacketConn) ReaderOverhead() int {
	return N.CalculateReaderOverhead(c.NetPacketConn)
}
func (c *generationPacketConn) ReaderMTU() int { return N.CalculateMTU(c.NetPacketConn, nil) }
func (c *generationPacketConn) WriterMTU() int { return N.CalculateMTU(nil, c.NetPacketConn) }
