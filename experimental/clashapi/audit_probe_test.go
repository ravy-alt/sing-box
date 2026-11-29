package clashapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sagernet/sing-box/adapter"

	"github.com/stretchr/testify/require"
)

type defaultURLProvider struct {
	*testProvider
	link string
}

func (p *defaultURLProvider) Status() adapter.SubscriptionStatus {
	return adapter.SubscriptionStatus{Name: p.Tag(), Ready: true, TestURL: p.link}
}

type committedResponseWriter struct {
	*httptest.ResponseRecorder
	check func()
}

func (w *committedResponseWriter) WriteHeader(code int) {
	w.check()
	w.ResponseRecorder.WriteHeader(code)
}
func (w *committedResponseWriter) Write(p []byte) (int, error) {
	w.check()
	return w.ResponseRecorder.Write(p)
}
func TestProviderSingleProbeUsesDefaultsAndCommitsBeforeResponse(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer target.Close()
	leaf := &providerProbe{&namedTestOutbound{name: "leaf"}}
	provider := &defaultURLProvider{testProvider: &testProvider{name: "provider", all: []string{"leaf"}}, link: target.URL}
	s, _ := probeServer(t, []adapter.Outbound{provider, leaf})
	w := &committedResponseWriter{ResponseRecorder: httptest.NewRecorder(), check: func() {
		require.NotNil(t, s.urlTestHistory.LoadURLTestHistory("leaf", target.URL), "history must be visible when the API responds")
	}}
	proxyProviderRouter(s).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/provider/leaf/healthcheck", nil))
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), target.URL)
}
