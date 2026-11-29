package transport

import (
	"context"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/dns"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestMergedRaceNegativeAtSharedDeadline(t *testing.T) {
	timeout := 30 * time.Millisecond
	group := raceTestGroup(t, timeout,
		func(ctx context.Context, q *mDNS.Msg) (*mDNS.Msg, error) {
			return raceTestReply(q, mDNS.RcodeNameError, ""), nil
		},
		func(ctx context.Context, q *mDNS.Msg) (*mDNS.Msg, error) { <-ctx.Done(); return nil, ctx.Err() })
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	response, err := group.Exchange(ctx, new(mDNS.Msg).SetQuestion("example.test.", mDNS.TypeA))
	require.NoError(t, err, "default caller and race budgets coincide; the received negative answer should remain usable")
	require.Equal(t, mDNS.RcodeNameError, response.Rcode)
}

func TestRaceErrorFormNXDOMAINKeepsWinnerAndTrace(t *testing.T) {
	ctx, trace := adapter.ContextWithDNSQueryTrace(context.Background())
	group := raceTestGroup(t, time.Second,
		func(ctx context.Context, q *mDNS.Msg) (*mDNS.Msg, error) {
			adapter.TraceOutbound(ctx, traceTestNode{tag: "negative-path"})
			return nil, dns.RcodeNameError
		},
		func(ctx context.Context, q *mDNS.Msg) (*mDNS.Msg, error) {
			return raceTestReply(q, mDNS.RcodeServerFailure, ""), nil
		},
	)
	response, err := group.Exchange(ctx, new(mDNS.Msg).SetQuestion("missing.test.", mDNS.TypeA))
	require.NoError(t, err)
	require.Equal(t, mDNS.RcodeNameError, response.Rcode)
	require.Equal(t, "0", trace.Server("race"))
	require.Equal(t, []string{"negative-path"}, trace.DialerChain(ctx))
}

func TestRaceWaitsForRequestedRecordBeyondCNAME(t *testing.T) {
	for _, typ := range []uint16{mDNS.TypeTXT, mDNS.TypeSRV, mDNS.TypeHTTPS} {
		group := raceTestGroup(t, time.Second,
			func(ctx context.Context, q *mDNS.Msg) (*mDNS.Msg, error) {
				r := new(mDNS.Msg).SetReply(q)
				r.Answer = []mDNS.RR{&mDNS.CNAME{Hdr: mDNS.RR_Header{Name: q.Question[0].Name, Rrtype: mDNS.TypeCNAME, Class: mDNS.ClassINET}, Target: "target.test."}}
				return r, nil
			},
			func(ctx context.Context, q *mDNS.Msg) (*mDNS.Msg, error) {
				time.Sleep(10 * time.Millisecond)
				r := new(mDNS.Msg).SetReply(q)
				rr := mDNS.TypeToRR[typ]()
				*rr.Header() = mDNS.RR_Header{Name: q.Question[0].Name, Rrtype: typ, Class: mDNS.ClassINET}
				r.Answer = []mDNS.RR{rr}
				return r, nil
			})
		r, err := group.Exchange(context.Background(), new(mDNS.Msg).SetQuestion("alias.test.", typ))
		require.NoError(t, err)
		require.Equal(t, typ, r.Answer[0].Header().Rrtype)
	}
}
