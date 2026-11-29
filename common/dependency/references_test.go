package dependency

import (
	"reflect"
	"testing"

	"github.com/sagernet/sing-box/option"

	"github.com/stretchr/testify/require"
)

func TestEndpointDNSReferencesParticipateInRewrite(t *testing.T) {
	for _, options := range []any{&option.OpenVPNDNSServerOptions{Endpoint: "vpn"}, &option.OpenConnectDNSServerOptions{Endpoint: "vpn"}} {
		var calls int
		err := VisitReferences(reflect.ValueOf(options), func(kind, tag string) (string, error) {
			require.Equal(t, "outbound", kind)
			require.Equal(t, "vpn", tag)
			calls++
			return "scoped-vpn", nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.Equal(t, "scoped-vpn", reflect.ValueOf(options).Elem().FieldByName("Endpoint").String())
	}
}
