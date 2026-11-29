package group

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestReviewTCPOnlyTolerance(t *testing.T) {
	a, b := smartNode("a", nil), smartNode("b", nil)
	a.Adapter = outbound.NewAdapter("test", "a", []string{"tcp"}, nil)
	b.Adapter = outbound.NewAdapter("test", "b", []string{"tcp"}, nil)
	tolerance := uint16(100)
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{Tolerance: &tolerance}, a, b)
	for tag, delay := range map[string]uint16{"a": 100, "b": 99} {
		s.history.StoreURLTestHistory(tag, &adapter.URLTestHistory{Time: time.Now(), URL: s.options.URL, Delay: delay})
	}
	s.best["tcp"] = "a"
	require.Equal(t, "a", s.Selected("tcp").Tag(), "a 1 ms improvement must not switch a TCP-only node when tolerance is 100 ms")
}

func TestReviewTCPOnlyFallbackAffinity(t *testing.T) {
	initial := smartNode("initial", func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, errors.New("target unavailable")
	})
	fallback := smartNode("fallback", func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		client, peer := net.Pipe()
		t.Cleanup(func() { peer.Close() })
		return client, nil
	})
	initial.Adapter = outbound.NewAdapter("test", "initial", []string{"tcp"}, nil)
	fallback.Adapter = outbound.NewAdapter("test", "fallback", []string{"tcp"}, nil)
	s, _ := smartFixture(t, option.SmartURLTestOutboundOptions{}, initial, fallback)
	for tag, delay := range map[string]uint16{"initial": 10, "fallback": 20} {
		s.history.StoreURLTestHistory(tag, &adapter.URLTestHistory{Time: time.Now(), URL: s.options.URL, Delay: delay})
	}
	dst := M.ParseSocksaddr("same-target.example:443")
	for i := 0; i < 2; i++ {
		conn, err := s.DialContext(context.Background(), "tcp", dst)
		require.NoError(t, err)
		conn.Close()
	}
	require.EqualValues(t, 1, initial.calls.Load(), "second dial should reuse the successful destination fallback")
}

func TestReviewURLTestFailureInvalidatesLeaf(t *testing.T) {
	leaf := smartNode("leaf", func(context.Context, string, M.Socksaddr) (net.Conn, error) { return nil, errors.New("dead") })
	inner := &historyTestGroup{smartNode("inner", leaf.DialContext), leaf, "https://inner.example/"}
	s, manager := smartFixture(t, option.SmartURLTestOutboundOptions{}, inner)
	g, err := NewURLTestGroup(s.ctx, manager, logger.NOP(), []adapter.Outbound{inner}, "https://outer.example/", time.Hour, 50, time.Hour, false)
	require.NoError(t, err)
	t.Cleanup(func() { g.Close() })
	s.history.StoreURLTestHistory("leaf", &adapter.URLTestHistory{Time: time.Now(), URL: g.link, Delay: 10})
	otherURL := "https://manual.example/"
	s.history.StoreURLTestHistory("leaf", &adapter.URLTestHistory{Time: time.Now(), URL: otherURL, Delay: 42})
	udp, err := urltest.NormalizeUDPTest(option.UDPTestOptions{})
	require.NoError(t, err)
	urltest.UDPResult{Options: udp, Outbound: "leaf", Started: time.Now(), Delay: 20}.Store(s.history)
	dialer := &URLTest{group: g, logger: logger.NOP()}
	_, err = dialer.DialContext(s.ctx, "tcp", M.ParseSocksaddr("target.example:443"))
	require.Error(t, err)
	require.Nil(t, s.history.LoadURLTestHistory("leaf", g.link), "business dial failure should invalidate the measured leaf used by the parent")
	require.NotNil(t, s.history.LoadURLTestHistory("leaf", otherURL))
	require.NotNil(t, s.history.LoadUDPHistory("leaf", udp))
}

func TestReviewUDPDisabledDetourDoesNotUseOldHealth(t *testing.T) {
	proxy := smartNode("proxy", nil)
	proxy.Adapter = outbound.NewAdapter("shadowsocks", "proxy", []string{"tcp", "udp"}, []string{"detour"})
	other := smartNode("other", nil)
	s, manager := smartFixture(t, option.SmartURLTestOutboundOptions{}, proxy, other)
	tcpOnly := smartNode("tcp-only", nil)
	tcpOnly.Adapter = outbound.NewAdapter("test", "tcp-only", []string{"tcp"}, nil)
	detour := &historyTestGroup{smartNode("detour", nil), tcpOnly, ""}
	manager.set(detour)
	manager.set(tcpOnly)
	recordSmartProbe(s, "proxy", 10, 10)
	recordSmartProbe(s, "other", 200, 200)
	require.ErrorIs(t, adapter.CheckOutboundDialerNetwork(s.ctx, proxy, manager, "udp"), adapter.ErrOutboundNetworkUnsupported)
	require.Equal(t, "other", s.Selected("udp").Tag(), "a known UDP-disabled detour must not outrank a UDP-capable node using stale history")
}

func TestNestedURLTestReranksWhenChildSelectionChanges(t *testing.T) {
	a, b, c := smartNode("a", nil), smartNode("b", nil), smartNode("c", nil)
	inner := &historyTestGroup{smartNode("inner", nil), a, "https://inner.test/"}
	s, manager := smartFixture(t, option.SmartURLTestOutboundOptions{}, inner, c)
	outer, err := NewURLTestGroup(s.ctx, manager, logger.NOP(), []adapter.Outbound{inner, c}, "https://outer.test/", time.Hour, 1, time.Hour, false)
	require.NoError(t, err)
	defer outer.Close()
	for tag, delay := range map[string]uint16{"a": 10, "b": 100, "c": 50} {
		s.history.StoreURLTestHistory(tag, &adapter.URLTestHistory{Time: time.Now(), URL: outer.link, Delay: delay})
	}
	require.Equal(t, "inner", outer.Selected("tcp").Tag())
	inner.selected = b
	require.Equal(t, "c", outer.Selected("tcp").Tag(), "parent selection must not depend on API traversal order or its next scheduled test")
	require.Empty(t, s.history.URLs("inner"))
}
func TestSmartToleranceDoesNotSwitchWhenCurrentTCPImproves(t *testing.T) {
	for _, delay := range []uint16{101, 100} {
		health := map[string]smartProbeHealth{"current": {tcp: delay, udp: 200}, "other": {tcp: 100, udp: 1}}
		require.Equal(t, "current", smartChooseHealthy([]string{"other", "current"}, health, "current", 50))
	}
	health := map[string]smartProbeHealth{"a": {tcp: 100, udp: 20}, "b": {tcp: 100, udp: 20}}
	require.Equal(t, "b", smartChooseHealthy([]string{"a", "b"}, health, "b", 0))
	require.Less(t, compareSmartHealth(smartProbeHealth{udp: 20}, smartProbeHealth{}), 0)
}
