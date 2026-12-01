package daemon

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/group"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type admissionTestManager struct {
	adapter.OutboundManager
	nodes map[string]adapter.Outbound
}

func (m *admissionTestManager) Outbound(tag string) (adapter.Outbound, bool) {
	node, found := m.nodes[tag]
	return node, found
}

type admissionTestNode struct{ outbound.Adapter }

func (n *admissionTestNode) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("offline")
}

func (n *admissionTestNode) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("unsupported")
}

func TestNativeURLTestRejectsFullQueueBeforeSpawning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(service.ContextWithDefaultRegistry(context.Background()))
		defer cancel()
		node := &admissionTestNode{outbound.NewAdapter("test", "node", []string{"tcp"}, nil)}
		manager := &admissionTestManager{nodes: map[string]adapter.Outbound{"node": node}}
		service.MustRegister[adapter.OutboundManager](ctx, manager)
		service.MustRegisterPtr(ctx, urltest.NewHistoryStorage())
		raw, err := group.NewSmartURLTest(ctx, nil, logger.NOP(), "smart", option.SmartURLTestOutboundOptions{Outbounds: []string{"node"}, MaxPendingTests: 2, MaxTestsPerMinute: 1})
		require.NoError(t, err)
		defer raw.(*group.SmartURLTest).Close()
		manager.nodes["smart"] = raw
		_, err = raw.(adapter.URLTestGroup).URLTest(ctx)
		require.Error(t, err) // All future requests must wait for the next minute.
		server := &StartedService{
			instance:      &Instance{ctx: ctx, outboundManager: manager},
			serviceStatus: &ServiceStatus{Status: ServiceStatus_STARTED},
		}
		request := &URLTestRequest{OutboundTag: "smart"}
		for range 2 {
			response, err := server.URLTest(context.Background(), request)
			require.NoError(t, err)
			require.NotNil(t, response)
		}
		for range 200 {
			response, err := server.URLTest(context.Background(), request)
			require.Nil(t, response)
			require.Equal(t, codes.ResourceExhausted, status.Code(err))
			require.ErrorContains(t, err, "too many pending URL tests")
			require.ErrorContains(t, err, "limit=2")
		}
		cancel()
		synctest.Wait()
	})
}
