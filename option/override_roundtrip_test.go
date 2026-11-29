package option

import (
	"testing"

	"github.com/sagernet/sing/common/json"

	"github.com/stretchr/testify/require"
)

func TestOverridePreservesEmptyResolverString(t *testing.T) {
	var dial DialerOptions
	require.NoError(t, json.Unmarshal([]byte(`{"domain_resolver":""}`), &dial))
	value := true
	changed, err := (&SubscriptionDialerOverride{TCPFastOpen: &value}).Apply(dial)
	require.NoError(t, err)
	require.True(t, changed.TCPFastOpen)
	require.NotNil(t, changed.DomainResolver)
	require.Empty(t, changed.DomainResolver.Server)
}
func TestHTTPClientObjectCannotSilentlyIgnoreReference(t *testing.T) {
	var client HTTPClientOptions
	require.ErrorContains(t, json.Unmarshal([]byte(`{"tag":"download"}`), &client), "references must use a string")
	require.NoError(t, json.Unmarshal([]byte(`"download"`), &client))
	require.Equal(t, "download", client.Tag)
}
