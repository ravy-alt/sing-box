package clashapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	boxDNS "github.com/sagernet/sing-box/dns"
	"github.com/sagernet/sing-box/dns/transport/fakeip"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

func TestMergedFakeIPQueryDoesNotCache(t *testing.T) {
	ctx := service.ContextWithDefaultRegistry(context.Background())
	registry := boxDNS.NewTransportRegistry()
	fakeip.RegisterTransport(registry)
	boxDNS.RegisterTransport[struct{}](registry, "test", func(_ context.Context, _ log.ContextLogger, tag string, _ struct{}) (adapter.DNSTransport, error) {
		return &diagnosticTransport{boxDNS.NewTransportAdapter("test", tag, nil)}, nil
	})
	manager := boxDNS.NewTransportManager(registry, nil, "same")
	ctx = service.ContextWith[adapter.DNSTransportManager](ctx, manager)
	logger := log.NewNOPFactory().Logger()
	require.NoError(t, manager.Create(ctx, logger, "same", "test", nil))
	inet4 := badoption.Prefix(netip.MustParsePrefix("198.18.0.0/15"))
	require.NoError(t, manager.Create(ctx, logger, "fake", "fakeip", &option.FakeIPDNSServerOptions{Inet4Range: &inet4}))
	router, err := boxDNS.NewRouter(ctx, log.NewNOPFactory(), option.DNSOptions{})
	require.NoError(t, err)
	scope := adapter.NewScope(ctx, logger)
	defer scope.Close()
	f, _ := manager.Transport("fake")
	require.NoError(t, f.Start(adapter.StartStateStart, scope))
	require.NoError(t, router.StartBootstrap(scope))
	s := &Server{ctx: ctx, dnsRouter: router}
	response := httptest.NewRecorder()
	dnsRouter(s).ServeHTTP(response, httptest.NewRequest("GET", "/query?name=example.com&type=A&server=fake", nil))
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	entries, err := s.dnsEntries()
	require.NoError(t, err)
	require.Empty(t, entries, "FakeIP addresses must not be independently cached by DNS query API")
}
