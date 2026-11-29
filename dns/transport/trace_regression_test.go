package transport

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type traceTestNode struct {
	adapter.Outbound
	tag string
}

func (n traceTestNode) Tag() string { return n.tag }

type traceTestDialer struct{ calls atomic.Int32 }

func (d *traceTestDialer) DialContext(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
	d.calls.Add(1)
	adapter.TraceOutbound(ctx, traceTestNode{tag: "actual-fallback"})
	return (&net.Dialer{}).DialContext(ctx, network, dst.String())
}
func (d *traceTestDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}
func TestDNSPooledConnectionRetainsActualDialerTrace(t *testing.T) {
	var calls atomic.Int32
	m := newQueryMultiplexer(queryMultiplexerOptions{
		dial: func(ctx context.Context) (net.Conn, error) {
			calls.Add(1)
			adapter.TraceOutbound(ctx, traceTestNode{tag: "actual-fallback"})
			a, b := net.Pipe()
			go func() {
				defer b.Close()
				for {
					q, err := ReadMessage(b)
					if err != nil {
						return
					}
					if WriteMessage(b, q.Id, new(mDNS.Msg).SetReply(q)) != nil {
						return
					}
				}
			}()
			return a, nil
		},
		write: func(c net.Conn, q *mDNS.Msg, id uint16) error { return WriteMessage(c, id, q) }, readNext: func(conn net.Conn) (*mDNS.Msg, error) { return ReadMessage(conn) },
	})
	defer m.Close()
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		ctx, trace := adapter.ContextWithDNSQueryTrace(ctx)
		_, err := m.Exchange(ctx, new(mDNS.Msg).SetQuestion("example.test.", mDNS.TypeA))
		cancel()
		require.NoError(t, err)
		require.Equal(t, []string{"actual-fallback"}, trace.DialerChain(ctx))
	}
	require.EqualValues(t, 1, calls.Load(), "second request reuses the first connection's route")
}
func TestDNSHTTPReuseRetainsActualDialerTrace(t *testing.T) {
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "answer") }))
	defer remote.Close()
	dialer := new(traceTestDialer)
	fallback := new(atomic.Bool)
	fallback.Store(true)
	transport := NewHTTPSTransportWrapper(dialer, M.ParseSocksaddr(remote.Listener.Addr().String()), fallback)
	defer transport.Close()
	for range 2 {
		ctx, trace := adapter.ContextWithDNSQueryTrace(context.Background())
		request, err := http.NewRequestWithContext(ctx, "GET", remote.URL, nil)
		require.NoError(t, err)
		response, err := transport.RoundTrip(request)
		require.NoError(t, err)
		_, err = io.ReadAll(response.Body)
		require.NoError(t, err)
		response.Body.Close()
		require.Equal(t, []string{"actual-fallback"}, trace.DialerChain(ctx))
	}
	require.EqualValues(t, 1, dialer.calls.Load())
}
