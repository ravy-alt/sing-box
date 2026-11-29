package clashapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type reviewDNSNetwork struct{ adapter.NetworkManager }

func (reviewDNSNetwork) FlushSystemDNSCache() {}

func TestReviewLegacyDNSFlushClearsSubscriptions(t *testing.T) {
	host, child := diagnosticAPIServer(t), diagnosticAPIServer(t)
	service.MustRegister[adapter.NetworkManager](host.ctx, reviewDNSNetwork{})
	host.outbound = diagnosticOutbounds{entries: []adapter.Outbound{diagnosticVisitor{router: child.dnsRouter}}}
	handler := dnsRouter(host)
	for _, scope := range []string{"", "subscription"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest("GET", "/query?name=example.com&type=A&server=same&scope="+scope, nil))
		require.Equal(t, http.StatusOK, response.Code)
	}
	entries, err := host.dnsEntries()
	require.NoError(t, err)
	require.Len(t, entries, 2)
	ctx := service.ContextWith[adapter.DNSRouter](host.ctx, host.dnsRouter)
	ctx = service.ContextWith[adapter.OutboundManager](ctx, host.outbound)
	response := httptest.NewRecorder()
	cacheRouter(ctx).ServeHTTP(response, httptest.NewRequest("POST", "/dns/flush", nil))
	require.Equal(t, http.StatusNoContent, response.Code)
	entries, err = host.dnsEntries()
	require.NoError(t, err)
	require.Empty(t, entries, "clear DNS cache in the dashboard settings should clear both host and active subscription caches")
}
