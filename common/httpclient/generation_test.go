package httpclient

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type auditHTTPTransport struct{ closed atomic.Bool }

func (t *auditHTTPTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
}
func (t *auditHTTPTransport) CloseIdleConnections() {}
func (t *auditHTTPTransport) Close() error          { t.closed.Store(true); return nil }

func TestManagerRetiresIdleProviderTransportWithoutAnotherRequest(t *testing.T) {
	updates := adapter.NewGroupUpdates()
	ctx := service.ContextWithPtr(context.Background(), updates)
	logger := log.NewNOPFactory().Logger()
	manager := NewManager(ctx, logger, nil, "")
	inner := new(auditHTTPTransport)
	transport := &ManagedTransport{updates: updates}
	transport.epoch.Store(&transportEpoch{transport: inner})
	manager.trackTransport(transport)
	scope := adapter.NewScope(ctx, logger)
	t.Cleanup(func() { require.NoError(t, scope.Close()) })
	require.NoError(t, manager.Start(adapter.StartStateInitialize, scope))
	require.NoError(t, manager.Start(adapter.StartStateStart, scope))
	require.False(t, inner.closed.Load())
	updates.Notify()
	require.Eventually(t, inner.closed.Load, time.Second, time.Millisecond)
}

func TestManagedTransportDrainsOldProviderGeneration(t *testing.T) {
	updates := adapter.NewGroupUpdates()
	old := new(auditHTTPTransport)
	next := new(auditHTTPTransport)
	transport := &ManagedTransport{updates: updates, factory: func() (innerTransport, error) { return next, nil }}
	transport.epoch.Store(&transportEpoch{transport: old})
	request, err := http.NewRequest("GET", "http://example.test", nil)
	require.NoError(t, err)
	response, err := transport.RoundTrip(request)
	require.NoError(t, err)
	updates.Notify()
	other, err := transport.RoundTrip(request)
	require.NoError(t, err)
	require.False(t, old.closed.Load(), "active response owns old epoch")
	require.NoError(t, response.Body.Close())
	require.True(t, old.closed.Load())
	other.Body.Close()
	require.NoError(t, transport.close())
	require.True(t, next.closed.Load())
	_, err = transport.RoundTrip(request)
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestManagedTransportCloseIncludesDrainingEpochs(t *testing.T) {
	updates := adapter.NewGroupUpdates()
	var pools []*auditHTTPTransport
	transport := &ManagedTransport{updates: updates, factory: func() (innerTransport, error) {
		p := new(auditHTTPTransport)
		pools = append(pools, p)
		return p, nil
	}}
	request, err := http.NewRequest("GET", "http://example.test", nil)
	require.NoError(t, err)
	for range 2 {
		response, err := transport.RoundTrip(request)
		require.NoError(t, err)
		defer response.Body.Close()
		updates.Notify()
	}
	require.False(t, pools[0].closed.Load())
	require.NoError(t, transport.close())
	for _, pool := range pools {
		require.True(t, pool.closed.Load())
	}
}
