package group

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestMergedSmartSlotsDoNotConsumeUntestedJobs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	node := smartNode("ready", func(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, dst.String())
	})
	node.Adapter = outbound.NewAdapter("test", "ready", []string{"tcp"}, nil)
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{URL: server.URL, TestConcurrency: 1}, node)
	// Model a previous timed-out operation that still occupies its actual slot.
	s.probeSlots <- struct{}{}
	released := make(chan struct{})
	go func() { defer close(released); time.Sleep(50 * time.Millisecond); <-s.probeSlots }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := s.URLTest(ctx)
	<-released
	require.NoError(t, err, "queued healthy nodes must not be dropped because a previous operation has not returned yet")
	require.Positive(t, node.calls.Load())
}
func TestMergedUDPEarlyCloseKeepsObservation(t *testing.T) {
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, smartNode("node", nil))
	u := &smartUDPSession{ctx: context.Background(), health: &s.health, key: smartCacheKey{"example.com", "udp"}, tag: "node"}
	u.sent()
	require.Len(t, s.health.pending, 1)
	u.stop()
	require.Len(t, s.health.pending, 1, "a sent but unanswered session must still be observed until its response deadline after normal close")
}
func TestMergedResolveKeepsDomainAffinity(t *testing.T) {
	// The route's resolved destination is passed as IP while its metadata retains the domain.
	node := smartNode("node", func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		c, p := net.Pipe()
		t.Cleanup(func() { p.Close() })
		return c, nil
	})
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, node)
	dst := M.ParseSocksaddr("192.0.2.1:443")
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{Destination: M.ParseSocksaddr("cdn.example:443"), Domain: "cdn.example", DestinationAddresses: []netip.Addr{dst.Addr}})
	conn, err := s.DialContext(ctx, "tcp", dst)
	require.NoError(t, err)
	conn.Close()
	cached, _, _ := s.cache.get(smartCacheKey{"cdn.example", "tcp"}, time.Now())
	require.Equal(t, "node", cached)
}
