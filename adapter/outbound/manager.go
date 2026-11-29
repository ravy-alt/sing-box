package outbound

import (
	"context"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service"
)

var _ adapter.OutboundManager = (*Manager)(nil)

type Manager struct {
	registry        adapter.OutboundRegistry
	endpoint        adapter.EndpointManager
	defaultTag      string
	access          sync.RWMutex
	outbounds       []adapter.Outbound
	outboundByTag   map[string]adapter.Outbound
	defaultOutbound adapter.Outbound
	sortedOutbounds []adapter.Outbound
}

func NewManager(registry adapter.OutboundRegistry, endpoint adapter.EndpointManager, defaultTag string) *Manager {
	return &Manager{
		registry:      registry,
		endpoint:      endpoint,
		defaultTag:    defaultTag,
		outboundByTag: make(map[string]adapter.Outbound),
	}
}

func (m *Manager) Initialize(defaultOutboundFallback func() (adapter.Outbound, error)) error {
	m.access.Lock()
	defer m.access.Unlock()
	if m.defaultTag != "" && m.defaultOutbound == nil {
		if adapter.IsSubscriptionSource(m.outboundByTag[m.defaultTag]) {
			return E.New("default outbound cannot be a subscription source; use import: ", m.defaultTag)
		}
		defaultTarget, loaded := providerOutbound(m.outbounds, m.defaultTag)
		if !loaded {
			defaultTarget, loaded = m.endpoint.Get(m.defaultTag)
		}
		if !loaded {
			return E.New("default outbound not found: ", m.defaultTag)
		}
		m.defaultOutbound = defaultTarget
	}
	if m.defaultOutbound == nil {
		directOutbound, err := defaultOutboundFallback()
		if err != nil {
			return E.Cause(err, "create direct outbound for fallback")
		}
		if _, exists := m.outboundByTag[directOutbound.Tag()]; exists {
			return E.New("fallback outbound tag conflicts with subscription source: ", directOutbound.Tag(), "; configure an explicit route.final")
		}
		m.outbounds = append(m.outbounds, directOutbound)
		m.outboundByTag[directOutbound.Tag()] = directOutbound
		m.defaultOutbound = directOutbound
	}
	sortedOutbounds, err := sortOutbounds(slices.Concat(m.outbounds, common.Map(m.endpoint.Endpoints(), func(it adapter.Endpoint) adapter.Outbound { return it })))
	if err != nil {
		return err
	}
	m.sortedOutbounds = sortedOutbounds
	return nil
}

func (m *Manager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	m.access.RLock()
	sortedOutbounds := m.sortedOutbounds
	m.access.RUnlock()
	for _, outbound := range sortedOutbounds {
		if endpoint, isEndpoint := outbound.(adapter.Endpoint); isEndpoint {
			if stage == adapter.StartStateStart {
				err := m.endpoint.StartEndpoint(endpoint)
				if err != nil {
					return err
				}
			}
			continue
		}
		lifecycle, isLifecycle := outbound.(adapter.Lifecycle)
		if !isLifecycle {
			continue
		}
		name := "outbound/" + outbound.Type() + "[" + outbound.Tag() + "]"
		err := scope.Start(name, lifecycle, stage)
		if err != nil {
			return err
		}
	}
	return nil
}

func sortOutbounds(outbounds []adapter.Outbound) ([]adapter.Outbound, error) {
	// Providers materialize their members during bootstrap, after Initialize.
	// Sort by the owner, but keep the member tag on the actual dialer/import.
	dependencies := make(map[string][]string, len(outbounds))
	for _, outbound := range outbounds {
		dependencies[outbound.Tag()] = slices.Clone(outbound.Dependencies())
	}
	for _, tags := range dependencies {
		for i, tag := range tags {
			if _, static := dependencies[tag]; !static {
				target, _ := providerOutbound(outbounds, tag)
				if member, ok := target.(adapter.ProvidedOutbound); ok {
					tags[i] = member.ProviderTag()
				}
			}
		}
	}
	sortedOutbounds := make([]adapter.Outbound, 0, len(outbounds))
	sorted := make(map[string]bool)
	for {
		canContinue := false
	sortOne:
		for _, outboundToSort := range outbounds {
			outboundTag := outboundToSort.Tag()
			if sorted[outboundTag] {
				continue
			}
			for _, dependency := range dependencies[outboundTag] {
				if !sorted[dependency] {
					continue sortOne
				}
			}
			sorted[outboundTag] = true
			canContinue = true
			sortedOutbounds = append(sortedOutbounds, outboundToSort)
		}
		if len(sorted) == len(outbounds) {
			break
		}
		if canContinue {
			continue
		}
		currentOutbound := common.Find(outbounds, func(it adapter.Outbound) bool {
			return !sorted[it.Tag()]
		})
		var lintOutbound func(oTree []string, oCurrent adapter.Outbound) error
		lintOutbound = func(oTree []string, oCurrent adapter.Outbound) error {
			problemOutboundTag := common.Find(dependencies[oCurrent.Tag()], func(it string) bool {
				return !sorted[it]
			})
			if common.Contains(oTree, problemOutboundTag) {
				return E.New("circular outbound dependency: ", strings.Join(oTree, " -> "), " -> ", problemOutboundTag)
			}
			problemOutbound := common.Find(outbounds, func(it adapter.Outbound) bool {
				return it.Tag() == problemOutboundTag
			})
			if problemOutbound == nil {
				return E.New("dependency[", problemOutboundTag, "] not found for outbound[", oCurrent.Tag(), "]")
			}
			return lintOutbound(append(oTree, problemOutboundTag), problemOutbound)
		}
		return nil, lintOutbound([]string{currentOutbound.Tag()}, currentOutbound)
	}
	return sortedOutbounds, nil
}

func (m *Manager) Outbounds() []adapter.Outbound {
	m.access.RLock()
	outbounds := append([]adapter.Outbound(nil), m.outbounds...)
	m.access.RUnlock()
	for _, outbound := range append([]adapter.Outbound(nil), outbounds...) {
		if provider, ok := outbound.(adapter.OutboundProvider); ok {
			outbounds = append(outbounds, provider.ProviderOutbounds()...)
		}
	}
	return outbounds
}

func (m *Manager) Outbound(tag string) (adapter.Outbound, bool) {
	m.access.RLock()
	outbound, found := m.outboundByTag[tag]
	m.access.RUnlock()
	if found {
		return outbound, true
	}
	m.access.RLock()
	outbounds := append([]adapter.Outbound(nil), m.outbounds...)
	m.access.RUnlock()
	if member, loaded := providerOutbound(outbounds, tag); loaded {
		return member, true
	}
	return m.endpoint.Get(tag)
}

func providerOutbound(outbounds []adapter.Outbound, tag string) (adapter.Outbound, bool) {
	for _, outbound := range outbounds {
		if provider, ok := outbound.(adapter.OutboundProvider); ok {
			if member, loaded := provider.ProviderOutbound(tag); loaded {
				return member, true
			}
		}
	}
	return nil, false
}

func (m *Manager) Default() adapter.Outbound {
	m.access.RLock()
	defer m.access.RUnlock()
	return m.defaultOutbound
}

func (m *Manager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, inboundType string, options any) error {
	if tag == "" {
		return os.ErrInvalid
	}
	outbound, err := m.registry.CreateOutbound(ctx, router, logger, tag, inboundType, options)
	if err != nil {
		return err
	}
	if updates := service.PtrFromContext[adapter.GroupUpdates](ctx); updates != nil && len(outbound.Dependencies()) > 0 {
		if mux, ok := outbound.(adapter.OutboundWithMultiplex); ok && mux.MultiplexEnabled() {
			outbound = newGenerationOutbound(ctx, logger, updates, outbound, func(ctx context.Context) (adapter.Outbound, error) {
				return m.registry.CreateOutbound(ctx, router, logger, tag, inboundType, options)
			})
		}
	}
	m.access.Lock()
	defer m.access.Unlock()
	_, loaded := m.outboundByTag[tag]
	if loaded {
		return E.New("duplicate outbound tag: ", tag)
	}
	m.outbounds = append(m.outbounds, outbound)
	m.outboundByTag[tag] = outbound
	if !adapter.IsSubscriptionSource(outbound) && (tag == m.defaultTag || (m.defaultTag == "" && m.defaultOutbound == nil)) {
		m.defaultOutbound = outbound
	}
	return nil
}
