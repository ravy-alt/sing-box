package route

import (
	"context"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/option"
	"github.com/stretchr/testify/require"
)

type auditHistoryGroup struct {
	adapter.URLTestGroup
	tag, link string
	updates   int
}

func (g *auditHistoryGroup) PerformUpdateCheck() { g.updates++ }
func (g *auditHistoryGroup) Tag() string         { return g.tag }
func (g *auditHistoryGroup) TestURL() string     { return g.link }

type auditHistoryLeaf struct {
	adapter.Outbound
	tag string
}

func (n *auditHistoryLeaf) Tag() string { return n.tag }
func TestDialFailureInvalidatesOnlyDialedLeafAndGroupURL(t *testing.T) {
	for _, mode := range []string{"tcp", "udp", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			history := urltest.NewHistoryStorage()
			group := &auditHistoryGroup{tag: "auto", link: "https://configured.test/"}
			leaf := &auditHistoryLeaf{tag: "leaf"}
			relay := &auditHistoryLeaf{tag: "relay"}
			for _, tag := range []string{"leaf", "relay"} {
				for _, link := range []string{group.link, "https://manual.test/"} {
					history.StoreURLTestHistory(tag, &adapter.URLTestHistory{URL: link, Time: time.Now(), Delay: 20})
				}
			}
			udp, err := urltest.NormalizeUDPTest(option.UDPTestOptions{})
			require.NoError(t, err)
			urltest.UDPResult{Options: udp, Outbound: "leaf", Started: time.Now(), Delay: 10}.Store(history)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = adapter.WithContext(ctx, &adapter.InboundContext{OutboundTrace: adapter.NewOutboundTrace([]adapter.Outbound{group, leaf, relay})})
			if mode == "cancelled" {
				cancel()
			}
			network := mode
			if mode == "cancelled" {
				network = "tcp"
			}
			(&ConnectionManager{urlTestHistory: history}).deleteURLTestHistory(ctx, network)
			if mode == "tcp" {
				require.Equal(t, 1, group.updates)
				require.Nil(t, history.LoadURLTestHistory("leaf", group.link))
			} else {
				require.Zero(t, group.updates)
				require.NotNil(t, history.LoadURLTestHistory("leaf", group.link))
			}
			require.NotNil(t, history.LoadURLTestHistory("leaf", "https://manual.test/"))
			require.NotNil(t, history.LoadURLTestHistory("relay", group.link))
			require.NotNil(t, history.LoadUDPHistory("leaf", udp))
		})
	}
}
