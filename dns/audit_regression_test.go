package dns

import (
	"context"
	"errors"
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/experimental/cachefile"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type auditExchange struct {
	*fakeDNSTransport
	exchange func(context.Context, *dns.Msg) (*dns.Msg, error)
}

func (s *auditExchange) Exchange(ctx context.Context, q *dns.Msg) (*dns.Msg, error) {
	return s.exchange(ctx, q)
}
func (s *auditExchange) ExchangeAsync(ctx context.Context, q *dns.Msg, cb func(*dns.Msg, error)) {
	r, e := s.exchange(ctx, q)
	cb(r, e)
}
func TestDNSCancellationIsNotConvertedToRcode(t *testing.T) {
	for _, async := range []bool{false, true} {
		c := diagnosticClient()
		ctx, cancel := context.WithCancel(context.Background())
		server := &auditExchange{fakeDNSTransport: &fakeDNSTransport{tag: "server"}, exchange: func(context.Context, *dns.Msg) (*dns.Msg, error) {
			cancel()
			return nil, errors.Join(RcodeServerFailure, context.Canceled)
		}}
		q := new(dns.Msg).SetQuestion("cancel.test.", dns.TypeA)
		var err error
		if async {
			done := make(chan error, 1)
			c.ExchangeAsync(ctx, server, q, adapter.DNSQueryOptions{}, nil, func(_ *dns.Msg, e error) { done <- e })
			err = <-done
		} else {
			_, err = c.Exchange(ctx, server, q, adapter.DNSQueryOptions{}, nil)
		}
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		entries, err := c.DNSCacheEntries()
		require.NoError(t, err)
		require.Empty(t, entries)
	}
}
func TestClearDNSAlsoClearsRejectedAndFencesInflightReject(t *testing.T) {
	ctx := context.Background()
	logger := log.NewNOPFactory().Logger()
	store := cachefile.New(ctx, logger, option.CacheFileOptions{Path: filepath.Join(t.TempDir(), "cache.db"), StoreRDRC: true})
	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, store.Start(adapter.StartStateInitialize, scope))
	defer scope.Close()
	client := diagnosticClient()
	client.rdrc = store
	require.NoError(t, store.SaveRDRC("server", "old.test.", dns.TypeA))
	server := &fakeDNSTransport{tag: "server", address: netip.MustParseAddr("192.0.2.1"), delay: 50 * time.Millisecond}
	done := make(chan error, 1)
	go func() {
		_, err := client.Exchange(ctx, server, new(dns.Msg).SetQuestion("pending.test.", dns.TypeA), adapter.DNSQueryOptions{}, func(*dns.Msg) bool { return false })
		done <- err
	}()
	require.Eventually(t, func() bool { return server.queryCount.Load() == 1 }, time.Second, time.Millisecond)
	_, err := client.DeleteDNSCacheEntries("", "")
	require.NoError(t, err)
	require.ErrorIs(t, <-done, ErrResponseRejected)
	require.False(t, store.LoadRDRC("server", "old.test.", dns.TypeA))
	require.False(t, store.LoadRDRC("server", "pending.test.", dns.TypeA))
}

type auditTraceNode struct{ adapter.Outbound }

func (auditTraceNode) Tag() string { return "actual-fallback" }
func TestDNSCachedAnswerKeepsActualDialer(t *testing.T) {
	client := diagnosticClient()
	server := &auditExchange{fakeDNSTransport: &fakeDNSTransport{tag: "server"}, exchange: func(ctx context.Context, q *dns.Msg) (*dns.Msg, error) {
		adapter.TraceOutbound(ctx, auditTraceNode{})
		return FixedResponse(0, q.Question[0], []netip.Addr{netip.MustParseAddr("192.0.2.1")}, 60), nil
	}}
	for range 2 {
		_, err := client.Exchange(context.Background(), server, new(dns.Msg).SetQuestion("trace.test.", dns.TypeA), adapter.DNSQueryOptions{}, nil)
		require.NoError(t, err)
		entries, err := client.DNSCacheEntries()
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, []string{"actual-fallback"}, entries[0].Info.DialerChain)
	}
}

func TestDNSBackgroundRefreshUpdatesRouteKeepsLastRequest(t *testing.T) {
	client := diagnosticClient()
	first := &fakeDNSTransport{tag: "server", address: netip.MustParseAddr("192.0.2.1")}
	ctx := adapter.ContextWithDNSQueryInfo(context.Background(), adapter.DNSQueryInfo{Purpose: "client", SourcePort: 12345})
	question := new(dns.Msg).SetQuestion("refresh.test.", dns.TypeA)
	_, err := client.Exchange(ctx, first, question, adapter.DNSQueryOptions{}, nil)
	require.NoError(t, err)
	next := &auditExchange{fakeDNSTransport: &fakeDNSTransport{tag: "server"}, exchange: func(ctx context.Context, q *dns.Msg) (*dns.Msg, error) {
		adapter.TraceOutbound(ctx, auditTraceNode{})
		return FixedResponse(0, q.Question[0], []netip.Addr{netip.MustParseAddr("192.0.2.2")}, 60), nil
	}}
	key := client.cache.Keys()[0]
	client.backgroundRefreshDNS(next, key, question, adapter.DNSQueryOptions{}, nil)
	require.Eventually(t, func() bool {
		entries, err := client.DNSCacheEntries()
		return err == nil && len(entries) == 1 && len(entries[0].Info.DialerChain) == 1 && entries[0].Info.DialerChain[0] == "actual-fallback" && entries[0].Info.SourcePort == 12345 && entries[0].Addresses[0] == "192.0.2.2"
	}, time.Second, time.Millisecond)
}
