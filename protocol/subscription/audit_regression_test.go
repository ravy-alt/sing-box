package subscription

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

func TestMergedNestedSourceDefaultDownloader(t *testing.T) {
	child := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"leaf"}]}`)
	}))
	defer child.Close()
	parent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"subscriptions":[{"tag":"child","url":%q}]}`, child.URL)
	}))
	defer parent.Close()
	_, ctx := startBox(t, fmt.Sprintf(`{"log":{"disabled":true},"outbounds":[{"type":"direct","tag":"direct"}],"subscriptions":[{"tag":"parent","url":%q,"http_client":{}}]}`, parent.URL))
	require.True(t, getSubscription(t, ctx, "parent").Status().Ready)
}

type reviewSlowProbe struct{ *testOutbound }

func (n *reviewSlowProbe) DialContext(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func TestMergedProviderTimeoutKeepsCompletedResults(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer target.Close()
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"good"},{"type":"review-slow","tag":"slow"}]}`)
	}))
	defer remote.Close()
	ctx := testContext()
	outbound.Register[testOptions](service.FromContext[adapter.OutboundRegistry](ctx).(*outbound.Registry), "review-slow", func(context.Context, adapter.Router, log.ContextLogger, string, testOptions) (adapter.Outbound, error) {
		return &reviewSlowProbe{&testOutbound{Adapter: outbound.NewAdapter("review-slow", "subscription/sub/slow", []string{"tcp"}, nil)}}, nil
	})
	_, ctx = startBoxWithContext(t, ctx, fmt.Sprintf(`{"log":{"disabled":true},"outbounds":[{"type":"subscription","tag":"sub","url":%q,"http_client":{},"download_timeout":"200ms","test_url":%q}]}`, remote.URL, target.URL))
	s := getSubscription(t, ctx, "sub")
	probeCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	results, err := s.URLTest(probeCtx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotEmpty(t, results, "the quick node completed successfully")
	require.NotNil(t, s.history.LoadURLTestHistory(memberTag("sub", "good"), target.URL), "successful measurements should not all disappear when a sibling times out")
}
func TestMergedNamedClientKeepsDeclaringDNS(t *testing.T) {
	child := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"leaf"}]}`)
	}))
	defer child.Close()
	childURL := strings.Replace(child.URL, "127.0.0.1", "child-download.invalid", 1)
	parent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"dns":{"servers":[{"type":"hosts","tag":"private-empty"}]},"outbounds":[{"type":"direct","tag":"local-direct"}],"subscriptions":[{"tag":"child","url":%q,"http_client":"download"}]}`, childURL)
	}))
	defer parent.Close()
	_, ctx := startBox(t, fmt.Sprintf(`{"log":{"disabled":true},"dns":{"servers":[{"type":"hosts","tag":"root-dns","predefined":{"child-download.invalid":"127.0.0.1"}}]},"http_clients":[{"tag":"download","version":1}],"outbounds":[{"type":"direct","tag":"direct"}],"subscriptions":[{"tag":"parent","url":%q,"http_client":{}}]}`, parent.URL))
	p := getSubscription(t, ctx, "parent")
	require.True(t, p.Status().Ready)
	require.Len(t, p.current.children, 1)
	c := p.current.children[0]
	require.True(t, c.Status().Ready, "root named client must not silently inherit the child's unrelated empty resolver: %s", c.Status().LastError)
}
func TestMergedRetryKeepsSavedSelection(t *testing.T) {
	var ready atomic.Bool
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"a"},{"type":"test","tag":"b"}]}`)
	}))
	defer remote.Close()
	ctx := testContext()
	cache := newResourceCache(nil)
	require.NoError(t, cache.StoreSelected("pick", memberTag("sub", "b")))
	service.MustRegister[adapter.SelectionCache](ctx, cache)
	_, ctx = startBoxWithContext(t, ctx, fmt.Sprintf(`{"log":{"disabled":true},"outbounds":[{"type":"direct","tag":"direct"},{"type":"selector","tag":"pick","import":[{"group":"sub"}],"empty_fallback":"direct"}],"subscriptions":[{"tag":"sub","url":%q,"http_client":{}}]}`, remote.URL))
	ready.Store(true)
	require.NoError(t, getSubscription(t, ctx, "sub").Refresh(ctx))
	pick := importGroup(t, ctx, "pick")
	require.Equal(t, memberTag("sub", "b"), pick.Selected("tcp").Tag(), "temporary empty fallback must not consume the stored initial selection")
}

func TestOfflineSubscriptionRejectsInvalidDownloaderAndOverride(t *testing.T) {
	var downloads atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { downloads.Add(1); w.WriteHeader(503) }))
	defer remote.Close()
	for _, fragment := range []string{`"http_client":{"detour":"typo"}`, `"http_client":"typo"`, `"http_client":{},"bootstrap_http_client":{"domain_resolver":"typo"}`, `"http_client":{},"override_dialer":{"detour":"typo"}`, `"http_client":{},"override_dialer":{"domain_resolver":"typo"}`} {
		t.Run(fragment, func(t *testing.T) {
			ctx := testContext()
			config := fmt.Sprintf(`{"log":{"disabled":true},"outbounds":[{"type":"subscription","tag":"sub","url":%q,%s}]}`, remote.URL, fragment)
			options, err := json.UnmarshalExtendedContext[option.Options](ctx, []byte(config))
			require.NoError(t, err)
			instance, err := box.New(box.Options{Options: options, Context: ctx})
			if err != nil {
				require.Contains(t, err.Error(), "typo")
				return
			}
			defer instance.Close()
			require.ErrorContains(t, instance.Start(), "typo")
		})
	}
	require.Zero(t, downloads.Load(), "invalid references must fail before download/retry")
}
func TestNestedOverrideResolverCanBeConstructedAfterSource(t *testing.T) {
	child := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"node"}]}`)
	}))
	defer child.Close()
	parent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"dns":{"servers":[{"type":"udp","tag":"resolver","server":"127.0.0.1","detour":"child"}]},"outbounds":[{"type":"subscription","tag":"child","url":%q,"http_client":{},"override_dialer":{"domain_resolver":"resolver"}}]}`, child.URL)
	}))
	defer parent.Close()
	// A true data-plane cycle must still be rejected after delayed reference validation.
	ctx := testContext()
	options, err := json.UnmarshalExtendedContext[option.Options](ctx, []byte(fmt.Sprintf(`{"log":{"disabled":true},"subscriptions":[{"tag":"parent","url":%q,"http_client":{}}]}`, parent.URL)))
	require.NoError(t, err)
	instance, err := box.New(box.Options{Options: options, Context: ctx})
	require.NoError(t, err)
	defer instance.Close()
	err = instance.Start()
	require.ErrorContains(t, err, "circular")
	require.NotContains(t, err.Error(), "not found")
}

func TestRetryRestoresSubscriptionDefaultAndKeepsManualChoice(t *testing.T) {
	var ready atomic.Bool
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, `{"outbounds":[{"type":"test","tag":"a"},{"type":"test","tag":"b"}]}`)
	}))
	defer remote.Close()
	_, ctx := startBox(t, fmt.Sprintf(`{"log":{"disabled":true},"outbounds":[{"type":"direct","tag":"direct"},{"type":"subscription","tag":"sub","url":%q,"http_client":{},"default":"b","empty_fallback":"direct"}]}`, remote.URL))
	sub := getSubscription(t, ctx, "sub")
	ready.Store(true)
	require.NoError(t, sub.Refresh(ctx))
	require.Equal(t, memberTag("sub", "b"), sub.Selected("tcp").Tag())
	require.True(t, sub.SelectOutbound(memberTag("sub", "a")))
	require.Equal(t, memberTag("sub", "a"), sub.Selected("tcp").Tag())
	require.NoError(t, sub.Refresh(ctx))
	require.Equal(t, memberTag("sub", "a"), sub.Selected("tcp").Tag())
}
