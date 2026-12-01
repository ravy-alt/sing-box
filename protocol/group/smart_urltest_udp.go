package group

import (
	"slices"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

type smartProbeHealth struct {
	tcp, udp           uint16
	tcpFailed          bool
	tcpKnown           bool
	udpRoute, udpKnown bool
}

func (h smartProbeHealth) unavailable() bool {
	return h.tcpFailed || (h.udpRoute && h.udpKnown && h.udp == 0)
}

func (h smartProbeHealth) tier() int {
	if h.udpRoute {
		if h.udp > 0 {
			return 0
		}
		if h.udpKnown {
			return 2
		}
		return 1
	}
	if h.tcp == 0 {
		return 2
	}
	if h.udp == 0 {
		return 1
	}
	return 0
}

func (s *SmartURLTest) probeHealth(outbound adapter.Outbound, network string) smartProbeHealth {
	health := smartProbeHealth{udpRoute: network == N.NetworkUDP}
	leaf, _ := urltest.ResolveNetwork(outbound, network)
	if leaf == nil {
		health.tcpFailed = true
		return health
	}
	if h := s.history.LoadURLTestObservation(leaf.Tag(), s.options.URL); h != nil {
		health.tcpKnown = true
		health.tcp = h.Delay
		health.tcpFailed = h.Delay == 0 && !health.udpRoute
	}
	// Capabilities can change independently of cached observations (detours,
	// selectors and provider refreshes). Never reuse an impossible UDP result.
	udpSupported := adapter.CheckOutboundDialerNetwork(s.ctx, leaf, service.FromContext[adapter.OutboundManager](s.ctx), N.NetworkUDP) == nil
	if health.udpRoute && !udpSupported {
		health.tcpFailed = true
		return health
	}
	if h := s.history.LoadUDPHistory(leaf.Tag(), *s.options.UDPTest); udpSupported && h != nil {
		health.udpKnown = true
		if h.Alive {
			health.udp = h.Delay
		}
	}
	return health
}

func (h smartProbeHealth) rankDelay() int {
	if h.udpRoute && h.tcp == 0 {
		return 65536
	}
	return int(h.tcp)
}

func compareSmartHealth(a, b smartProbeHealth) int {
	if tier := a.tier() - b.tier(); tier != 0 {
		return tier
	}
	if tcp := a.rankDelay() - b.rankDelay(); tcp != 0 {
		return tcp
	}
	udpDelay := func(delay uint16) int {
		if delay == 0 {
			return 65536
		}
		return int(delay)
	}
	return udpDelay(a.udp) - udpDelay(b.udp)
}

func smartChooseHealthy(tags []string, health map[string]smartProbeHealth, current string, tolerance uint16) string {
	best := ""
	for _, tag := range tags {
		if health[tag].unavailable() {
			continue
		}
		if best == "" || compareSmartHealth(health[tag], health[best]) < 0 {
			best = tag
		}
	}
	if best == "" {
		return ""
	}
	old, candidate := health[current], health[best]
	if slices.Contains(tags, current) && !old.unavailable() && old.tier() == candidate.tier() {
		if old.tcp == 0 && candidate.tcp == 0 && old.udp == candidate.udp {
			return current
		} // No measurement yet: preserve startup affinity.
		// Apply hysteresis within each capability tier, including TCP-only nodes.
		// Within the TCP tolerance, retain the current node even at equal TCP
		// latency. With zero tolerance the UDP latency breaks exact TCP ties.
		if compareSmartHealth(old, candidate) == 0 {
			return current
		}
		if old.tcp > 0 && candidate.tcp > 0 && uint32(old.tcp) <= uint32(candidate.tcp)+uint32(tolerance) && (tolerance > 0 || compareSmartHealth(old, candidate) <= 0) {
			return current
		}
	}
	return best
}

func (s *SmartURLTest) usableAffinity(network string, cached string, candidates []adapter.Outbound, best string) bool {
	var previous, preferred adapter.Outbound
	for _, candidate := range candidates {
		if candidate.Tag() == cached {
			previous = candidate
		}
		if candidate.Tag() == best {
			preferred = candidate
		}
	}
	if previous == nil || preferred == nil {
		return false
	}
	a, b := s.probeHealth(previous, network), s.probeHealth(preferred, network)
	if a.unavailable() || a.tier() > b.tier() {
		return false
	}
	if network == N.NetworkTCP {
		return true
	}
	// A working TCP dial cannot validate UDP. Do not let its cached affinity
	// undo a switch away from an unanswered UDP probe.
	return cached == best || a.udp > 0 || (!a.udpRoute && a.tcp == 0) || (a.udpRoute && !a.udpKnown)
}
