package subscription

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type reviewCaptureOutbound struct {
	outbound.Adapter
	mu           *sync.Mutex
	destinations *[]M.Socksaddr
}

func (o *reviewCaptureOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	o.mu.Lock()
	*o.destinations = append(*o.destinations, destination)
	o.mu.Unlock()
	return (&net.Dialer{}).DialContext(ctx, network, destination.String())
}
func (o *reviewCaptureOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, fmt.Errorf("not used")
}

func TestReviewDownloaderUsesExplicitClientResolverAndDetour(t *testing.T) {
	for _, client := range []string{`"download"`, `{"version":1,"detour":"capture","domain_resolver":"download-dns","headers":{"X-Download-Test":"chosen"}}`} {
		t.Run(client, func(t *testing.T) {
			var mu sync.Mutex
			var destinations []M.Socksaddr
			var headers []string
			remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				headers = append(headers, r.Header.Get("X-Download-Test"))
				mu.Unlock()
				fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"leaf"}]}`)
			}))
			defer remote.Close()
			ctx := testContext()
			outbound.Register[struct{}](service.FromContext[adapter.OutboundRegistry](ctx).(*outbound.Registry), "review-capture", func(context.Context, adapter.Router, log.ContextLogger, string, struct{}) (adapter.Outbound, error) {
				return &reviewCaptureOutbound{Adapter: outbound.NewAdapter("review-capture", "capture", []string{"tcp"}, nil), mu: &mu, destinations: &destinations}, nil
			})
			config := fmt.Sprintf(`{"log":{"disabled":true},"dns":{"servers":[{"type":"hosts","tag":"empty"},{"type":"hosts","tag":"download-dns","predefined":{"download-test.invalid":"127.0.0.1"}}],"final":"empty"},"http_clients":[{"tag":"default","version":1,"domain_resolver":"empty","headers":{"X-Download-Test":"wrong"}},{"tag":"download","version":1,"detour":"capture","domain_resolver":"download-dns","headers":{"X-Download-Test":"chosen"}}],"route":{"final":"direct","default_http_client":"default"},"outbounds":[{"type":"direct","tag":"direct"},{"type":"review-capture","tag":"capture"},{"type":"subscription","tag":"sub","url":%q,"http_client":%s,"download_timeout":"1s"}]}`, strings.Replace(remote.URL, "127.0.0.1", "download-test.invalid", 1), client)
			_, ctx = startBoxWithContext(t, ctx, config)
			s := getSubscription(t, ctx, "sub")
			require.True(t, s.Status().Ready, s.Status().LastError)
			require.NoError(t, s.Refresh(ctx))
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{"chosen", "chosen"}, headers)
			require.Len(t, destinations, 2)
			for _, destination := range destinations {
				require.Empty(t, destination.Fqdn, "explicit resolver should resolve before the configured detour receives the target")
				require.Equal(t, "127.0.0.1", destination.Addr.String())
			}
		})
	}
}
