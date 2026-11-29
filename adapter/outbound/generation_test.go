package outbound

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

type poolTestOutbound struct {
	Adapter
	closed atomic.Bool
}

func (n *poolTestOutbound) Start(stage adapter.StartStage, s *adapter.Scope) error {
	if stage == adapter.StartStateInitialize {
		s.Add(func() error { n.closed.Store(true); return nil })
	}
	return nil
}
func (n *poolTestOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	a, b := net.Pipe()
	go func() {
		defer b.Close()
		buffer := make([]byte, 1)
		for {
			if _, err := b.Read(buffer); err != nil {
				return
			}
		}
	}()
	return a, nil
}
func (n *poolTestOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return net.ListenPacket("udp", "127.0.0.1:0")
}
func TestDetouredPoolRetiresOnlyAfterLastTCPAndUDPLease(t *testing.T) {
	ctx := context.Background()
	logger := log.NewNOPFactory().Logger()
	updates := adapter.NewGroupUpdates()
	newNode := func() *poolTestOutbound {
		return &poolTestOutbound{Adapter: NewAdapter("pool", "node", []string{"tcp", "udp"}, []string{"provider"})}
	}
	old := newNode()
	var created atomic.Int32
	wrapper := newGenerationOutbound(ctx, logger, updates, old, func(context.Context) (adapter.Outbound, error) { created.Add(1); return newNode(), nil })
	scope := adapter.NewScope(ctx, logger)
	defer scope.Close()
	for _, stage := range adapter.ListStartStages {
		require.NoError(t, wrapper.Start(stage, scope))
	}
	stream, err := wrapper.DialContext(ctx, "tcp", M.Socksaddr{})
	require.NoError(t, err)
	packet, err := wrapper.ListenPacket(ctx, M.Socksaddr{})
	require.NoError(t, err)
	updates.Notify()
	next, err := wrapper.DialContext(ctx, "tcp", M.Socksaddr{})
	require.NoError(t, err)
	defer next.Close()
	require.EqualValues(t, 1, created.Load())
	require.False(t, old.closed.Load())
	require.NoError(t, stream.Close())
	require.False(t, old.closed.Load())
	require.NoError(t, packet.Close())
	require.Eventually(t, old.closed.Load, time.Second, time.Millisecond)
	require.NoError(t, wrapper.Close())
	_, err = wrapper.DialContext(ctx, "tcp", M.Socksaddr{})
	require.ErrorIs(t, err, net.ErrClosed)
}

type latePoolOutbound struct {
	*poolTestOutbound
	started chan context.Context
	tcp     net.Conn
	udp     net.PacketConn
}

func (n *latePoolOutbound) DialContext(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
	n.started <- ctx
	<-ctx.Done()
	return n.tcp, nil // Deliberately simulate a non-cooperative transport.
}
func (n *latePoolOutbound) ListenPacket(ctx context.Context, _ M.Socksaddr) (net.PacketConn, error) {
	n.started <- ctx
	<-ctx.Done()
	return n.udp, nil
}
func TestDetouredPoolCloseCancelsAndClosesLateConnections(t *testing.T) {
	for _, network := range []string{"tcp", "udp"} {
		t.Run(network, func(t *testing.T) {
			a, b := net.Pipe()
			defer b.Close()
			packet, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			defer packet.Close()
			defer a.Close()
			node := &latePoolOutbound{poolTestOutbound: &poolTestOutbound{Adapter: NewAdapter("pool", "node", []string{"tcp", "udp"}, nil)}, started: make(chan context.Context, 1), tcp: a, udp: packet}
			wrapper := newGenerationOutbound(context.Background(), log.NewNOPFactory().Logger(), adapter.NewGroupUpdates(), node, nil)
			done := make(chan error, 1)
			go func() {
				var err error
				if network == "tcp" {
					_, err = wrapper.DialContext(context.Background(), network, M.Socksaddr{})
				} else {
					_, err = wrapper.ListenPacket(context.Background(), M.Socksaddr{})
				}
				done <- err
			}()
			<-node.started
			require.NoError(t, wrapper.Close())
			select {
			case err := <-done:
				require.ErrorIs(t, err, net.ErrClosed)
			case <-time.After(time.Second):
				t.Fatal("in-flight dial survived pool close")
			}
			if network == "tcp" {
				_, err = a.Write([]byte{1})
			} else {
				_, err = packet.WriteTo([]byte{1}, packet.LocalAddr())
			}
			require.Error(t, err, "late returned connection must be closed")
		})
	}
}
