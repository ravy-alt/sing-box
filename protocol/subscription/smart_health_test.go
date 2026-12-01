package subscription

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

func nestedSmartFixture(t *testing.T) (context.Context, adapter.Outbound, string) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	t.Cleanup(target.Close)
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"outbounds":[{"type":"direct","tag":"leaf"},{"type":"smart-urltest","tag":"inner","outbounds":["leaf"],"url":%q,"interval":"24h","udp_test":{"server":"127.0.0.1","server_port":1,"domain":"custom.example","timeout":"1ms"}}]}`, target.URL)
	}))
	t.Cleanup(source.Close)
	_, ctx := startBox(t, configFor(source.URL, ""))
	ob, found := service.FromContext[adapter.OutboundManager](ctx).Outbound(memberTag("sub", "inner"))
	require.True(t, found)
	return ctx, ob, target.URL
}
func TestNestedSmartUDPSettings(t *testing.T) {
	_, ob, _ := nestedSmartFixture(t)
	got := urltest.OutboundUDPTestOptions(ob)
	require.Equal(t, "127.0.0.1", got.Server, "panel must receive subscription Smart group's configured UDP server")
	require.EqualValues(t, 1, got.ServerPort)
	require.Equal(t, "custom.example.", got.Domain)
	require.Equal(t, time.Millisecond, time.Duration(got.Timeout))
}
func TestNestedSmartHistoryVisible(t *testing.T) {
	ctx, ob, link := nestedSmartFixture(t)
	control, _ := adapter.OutboundGroupFor(ob)
	result, err := control.(adapter.URLTestGroup).URLTest(context.Background())
	require.NoError(t, err)
	require.NotEmpty(t, result)
	leaf := urltest.SelectedLeaf(ob)
	require.NotNil(t, leaf)
	public := service.PtrFromContext[urltest.HistoryStorage](ctx)
	require.NotNil(t, public.LoadURLTestHistory(leaf.Tag(), link), "automatic nested group measurement must be visible in common API history")
	settings := urltest.OutboundUDPTestOptions(ob)
	require.NotNil(t, public.LoadUDPHistory(leaf.Tag(), settings), "internal UDP observations must also reach the API")
	public.StoreURLTestHistory(leaf.Tag(), &adapter.URLTestHistory{URL: link, Time: time.Now().Add(time.Hour), Delay: 123})
	s := getSubscription(t, ctx, "sub")
	s.mu.Lock()
	current := s.current
	s.mu.Unlock()
	require.EqualValues(t, 123, current.history.LoadURLTestHistory(leaf.Tag(), link).Delay, "API observations must also reach the inner group")
}

func TestNestedSmartURLTestAdmissionAndLeaseRelease(t *testing.T) {
	ctx, ob, _ := nestedSmartFixture(t)
	control, found := adapter.OutboundGroupFor(ob)
	require.True(t, found)
	preparer, ok := control.(adapter.URLTestPreparer)
	require.True(t, ok, "subscription controls must expose synchronous admission")
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var tasks []func() (map[string]uint16, error)
	defer func() {
		cancel()
		for _, task := range tasks {
			task()
		}
	}()
	generation := getSubscription(t, ctx, "sub").activeSnapshot()
	require.NotNil(t, generation)
	defer generation.release()
	for range 16 {
		run, err := preparer.PrepareURLTest(requestCtx)
		require.NoError(t, err)
		tasks = append(tasks, run)
	}
	run, err := preparer.PrepareURLTest(requestCtx)
	require.Nil(t, run)
	require.ErrorIs(t, err, adapter.ErrURLTestQueueFull)
	_, err = control.(adapter.URLTestGroup).URLTest(requestCtx)
	require.ErrorIs(t, err, adapter.ErrURLTestQueueFull, "sync and async calls share the concrete group's limit")
	generation.mu.Lock()
	leases := generation.refs
	generation.mu.Unlock()
	require.GreaterOrEqual(t, leases, 17, "every accepted task leases its generation")
	cancel()
	for _, task := range tasks {
		_, err = task()
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Eventually(t, func() bool {
		generation.mu.Lock()
		defer generation.mu.Unlock()
		return generation.refs == 1
	}, time.Second, time.Millisecond)
	// Capacity becomes available again through the same stable control handle.
	run, err = preparer.PrepareURLTest(requestCtx)
	require.Nil(t, run)
	require.ErrorIs(t, err, context.Canceled)
	freshCtx, stop := context.WithCancel(ctx)
	run, err = preparer.PrepareURLTest(freshCtx)
	stop()
	require.NoError(t, err)
	_, err = run()
	require.ErrorIs(t, err, context.Canceled)
}
