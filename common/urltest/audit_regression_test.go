package urltest

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type reviewNoDeadline struct{ net.Conn }

func (*reviewNoDeadline) SetDeadline(time.Time) error { return os.ErrInvalid }
func TestMergedUDPUnsupportedDeadline(t *testing.T) {
	client, peer := net.Pipe()
	defer peer.Close()
	defer client.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b := make([]byte, 4096)
		n, err := peer.Read(b)
		if err != nil {
			return
		}
		q := new(dns.Msg)
		if q.Unpack(b[:n]) != nil {
			return
		}
		r := new(dns.Msg).SetReply(q)
		r.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: q.Question[0].Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60}, A: net.IPv4(192, 0, 2, 1)}}
		wire, _ := r.Pack()
		peer.Write(wire)
	}()
	node := &udpProbeNode{Adapter: outbound.NewAdapter("test", "node", []string{"udp"}, nil), dial: func(context.Context, string, M.Socksaddr) (net.Conn, error) { return &reviewNoDeadline{client}, nil }}
	result := UDPTestWithResult(context.Background(), option.UDPTestOptions{}, node)
	<-done
	require.NoError(t, result.Err, "valid DNS responder should be probed even when the connection does not implement socket deadlines")
}

func TestBoundedTCPProbeCapacityDoesNotInvalidateUntestedNode(t *testing.T) {
	require.Eventually(t, func() bool { return len(tcpProbeSlots) == 0 }, time.Second, time.Millisecond)
	for range cap(tcpProbeSlots) {
		tcpProbeSlots <- struct{}{}
	}
	defer func() {
		for range cap(tcpProbeSlots) {
			<-tcpProbeSlots
		}
	}()
	node := &udpProbeNode{Adapter: outbound.NewAdapter("test", "untested", []string{"tcp"}, nil), dial: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		t.Error("saturated probe must not dial")
		return nil, net.ErrClosed
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := BoundedURLTestWithResult(ctx, "https://test.invalid/", node)
	require.ErrorIs(t, result.Err, context.DeadlineExceeded)
	require.Empty(t, result.Outbound, "capacity exhaustion must not be attributed to a node failure")
}
