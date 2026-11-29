package quic

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/quic-go/http3"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type h3TraceNode struct{ adapter.Outbound }

func (h3TraceNode) Tag() string { return "h3-actual-relay" }

type h3TraceDialer struct{ calls atomic.Int32 }

func (d *h3TraceDialer) DialContext(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
	d.calls.Add(1)
	adapter.TraceOutbound(ctx, h3TraceNode{})
	return (&net.Dialer{}).DialContext(ctx, network, dst.String())
}
func (d *h3TraceDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}
func TestHTTP3DNSReusePreservesTrace(t *testing.T) {
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	config := certificate.TLS.Clone()
	certificate.Close()
	config.NextProtos = []string{http3.NextProtoH3}
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	var failNext atomic.Bool
	server := &http3.Server{TLSConfig: config, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		var q mDNS.Msg
		if q.Unpack(raw) != nil {
			return
		}
		if failNext.Swap(false) {
			panic(http.ErrAbortHandler)
		}
		answer := new(mDNS.Msg).SetReply(&q)
		data, _ := answer.Pack()
		w.Header().Set("Content-Type", "application/dns-message")
		w.Write(data)
	})}
	done := make(chan error, 1)
	go func() { done <- server.Serve(packet) }()
	defer func() { server.Close(); packet.Close(); <-done }()
	endpoint := M.SocksaddrFromNet(packet.LocalAddr())
	destination, _ := url.Parse("https://" + endpoint.String() + "/dns-query")
	dialer := new(h3TraceDialer)
	tlsConfig, err := tls.NewSTDClient(context.Background(), nil, endpoint.AddrString(), option.OutboundTLSOptions{Insecure: true, ALPN: []string{http3.NextProtoH3}})
	require.NoError(t, err)
	client := &HTTP3Transport{dialer: dialer, serverAddr: endpoint, tlsConfig: tlsConfig, destination: destination, headers: make(http.Header)}
	client.transport = client.newTransport()
	defer client.transport.Close()
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		ctx, trace := adapter.ContextWithDNSQueryTrace(ctx)
		_, err := client.Exchange(ctx, new(mDNS.Msg).SetQuestion("example.test.", mDNS.TypeA))
		cancel()
		require.NoError(t, err)
		require.Equal(t, []string{"h3-actual-relay"}, trace.DialerChain(ctx))
	}
	require.EqualValues(t, 1, dialer.calls.Load())
	failNext.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ctx, trace := adapter.ContextWithDNSQueryTrace(ctx)
	_, err = client.Exchange(ctx, new(mDNS.Msg).SetQuestion("retry.test.", mDNS.TypeA))
	require.NoError(t, err, "a failed HTTP/3 session should be replaced and the DNS request retried once")
	require.EqualValues(t, 2, dialer.calls.Load())
	require.Equal(t, []string{"h3-actual-relay"}, trace.DialerChain(ctx), "a retried request must retain only its final session")
}
