package quic

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"sync"

	"github.com/sagernet/quic-go"
	"github.com/sagernet/quic-go/http3"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/dialer"
	"github.com/sagernet/sing-box/common/tls"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/dns"
	"github.com/sagernet/sing-box/dns/transport"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	sQUIC "github.com/sagernet/sing-quic"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	sHTTP "github.com/sagernet/sing/protocol/http"

	mDNS "github.com/miekg/dns"
)

var _ adapter.DNSTransport = (*HTTP3Transport)(nil)

func RegisterHTTP3Transport(registry *dns.TransportRegistry) {
	dns.RegisterTransport[option.RemoteHTTPSDNSServerOptions](registry, C.DNSTypeHTTP3, NewHTTP3)
}

type HTTP3Transport struct {
	dns.TransportAdapter
	logger          logger.ContextLogger
	dialer          N.Dialer
	destination     *url.URL
	headers         http.Header
	serverAddr      M.Socksaddr
	tlsConfig       tls.Config
	transportAccess sync.Mutex
	transport       *http3DNSPool
}

func NewHTTP3(ctx context.Context, logger log.ContextLogger, tag string, options option.RemoteHTTPSDNSServerOptions) (adapter.DNSTransport, error) {
	transportDialer, err := dns.NewRemoteDialer(ctx, options.RemoteDNSServerOptions)
	if err != nil {
		return nil, err
	}
	tlsOptions := common.PtrValueOrDefault(options.TLS)
	tlsOptions.Enabled = true
	tlsConfig, err := tls.NewClientWithOptions(tls.ClientOptions{
		Context:        ctx,
		Logger:         logger,
		ServerAddress:  options.Server,
		Options:        tlsOptions,
		DomainResolver: options.DomainResolver,
		DirectResolver: true,
	})
	if err != nil {
		return nil, err
	}
	tlsConfig.SetNextProtos([]string{http3.NextProtoH3})
	_, err = tlsConfig.STDConfig()
	if err != nil {
		return nil, err
	}
	headers := options.Headers.Build()
	host := headers.Get("Host")
	if host != "" {
		headers.Del("Host")
	} else {
		if tlsConfig.ServerName() != "" {
			host = tlsConfig.ServerName()
		} else {
			host = options.Server
		}
	}
	destinationAddress := M.ParseSocksaddrHostPort(host, options.ServerPort)
	destinationURL := url.URL{Scheme: "https"}
	if options.ServerPort != 0 && options.ServerPort != 443 {
		destinationURL.Host = destinationAddress.String()
	} else if destinationAddress.IsIPv6() {
		destinationURL.Host = "[" + destinationAddress.AddrString() + "]"
	} else {
		destinationURL.Host = destinationAddress.AddrString()
	}
	path := options.Path
	if path == "" {
		path = "/dns-query"
	}
	err = sHTTP.URLSetPath(&destinationURL, path)
	if err != nil {
		return nil, err
	}
	serverAddr := options.DNSServerAddressOptions.Build()
	if serverAddr.Port == 0 {
		serverAddr.Port = 443
	}
	if !serverAddr.IsValid() {
		return nil, E.New("invalid server address: ", serverAddr)
	}
	t := &HTTP3Transport{
		TransportAdapter: dns.NewTransportAdapterWithRemoteOptions(C.DNSTypeHTTP3, tag, options.RemoteDNSServerOptions),
		logger:           logger,
		dialer:           transportDialer,
		destination:      &destinationURL,
		headers:          headers,
		serverAddr:       serverAddr,
		tlsConfig:        tlsConfig,
	}
	t.transport = t.newTransport()
	return t, nil
}

// Own the HTTP/3 session so every request can retain its actual dial trace.
// http3.Transport's GotConn exposes only addresses, which cannot identify
// multiplexed proxy sessions reliably.
type http3DNSClient struct {
	*http3.ClientConn
	trace *adapter.OutboundTrace
}
type http3DNSPool struct {
	pool *transport.ConnPool[*http3DNSClient]
	dial func(context.Context) (*http3DNSClient, error)
}
type http3DNSBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *http3DNSBody) Close() error { err := b.ReadCloser.Close(); b.once.Do(b.release); return err }
func (t *HTTP3Transport) newTransport() *http3DNSPool {
	p := &http3DNSPool{pool: transport.NewConnPool(transport.ConnPoolOptions[*http3DNSClient]{
		Mode:    transport.ConnPoolSingle,
		IsAlive: func(c *http3DNSClient) bool { return c != nil && c.Context().Err() == nil },
		Close:   func(c *http3DNSClient, _ error) { _ = c.CloseWithError(0, "") },
	})}
	p.dial = func(ctx context.Context) (*http3DNSClient, error) {
		trace := adapter.NewOutboundTrace(nil)
		ctx = adapter.WithContext(ctx, &adapter.InboundContext{OutboundTrace: trace})
		conn, err := t.dialer.DialContext(ctx, N.NetworkUDP, t.serverAddr)
		if err != nil {
			return nil, err
		}
		session, err := sQUIC.DialEarly(ctx, conn, t.tlsConfig, &quic.Config{InitialPacketSize: 1200, EnableDatagrams: true})
		if err != nil {
			conn.Close()
			return nil, err
		}
		go func() { <-session.Context().Done(); conn.Close() }()
		client := (&http3.Transport{}).NewClientConn(session)
		return &http3DNSClient{client, trace}, nil
	}
	return p
}
func (p *http3DNSPool) RoundTrip(request *http.Request) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		conn, _, err := p.pool.Acquire(request.Context(), p.dial)
		if err != nil {
			return nil, err
		}
		if metadata := adapter.ContextFrom(request.Context()); metadata != nil {
			metadata.OutboundTrace.SetTransport(p, conn.trace)
		}
		response, err := conn.RoundTrip(request)
		if err == nil {
			response.Body = &http3DNSBody{ReadCloser: response.Body, release: func() { p.pool.Release(conn, true) }}
			return response, nil
		}
		if request.Context().Err() != nil {
			p.pool.Release(conn, true)
			return nil, err
		}
		p.pool.Release(conn, false)
		if attempt != 0 || request.GetBody == nil {
			return nil, err
		}
		// DNS queries are replayable. Retry once on a new session after a
		// GOAWAY, rejected stream or connection failure, as Transport did.
		body, bodyErr := request.GetBody()
		if bodyErr != nil {
			return nil, bodyErr
		}
		request = request.Clone(request.Context())
		request.Body = body
	}
}
func (p *http3DNSPool) Close() error { return p.pool.Close() }

func (t *HTTP3Transport) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	scope.Add(func() error {
		t.transportAccess.Lock()
		defer t.transportAccess.Unlock()
		return t.transport.Close()
	})
	return dialer.InitializeDetour(t.dialer)
}

func (t *HTTP3Transport) Reset() {
	t.transportAccess.Lock()
	defer t.transportAccess.Unlock()
	t.transport.Close()
	t.transport = t.newTransport()
}

func (t *HTTP3Transport) Exchange(ctx context.Context, message *mDNS.Msg) (*mDNS.Msg, error) {
	exMessage := message.Copy()
	exMessage.Id = 0
	exMessage.Compress = true
	requestBuffer := buf.NewSize(1 + message.Len())
	rawMessage, err := exMessage.PackBuffer(requestBuffer.FreeBytes())
	if err != nil {
		requestBuffer.Release()
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, t.destination.String(), bytes.NewReader(rawMessage))
	if err != nil {
		requestBuffer.Release()
		return nil, err
	}
	request.Header = t.headers.Clone()
	request.Header.Set("Content-Type", transport.MimeType)
	request.Header.Set("Accept", transport.MimeType)
	t.transportAccess.Lock()
	currentTransport := t.transport
	t.transportAccess.Unlock()
	response, err := currentTransport.RoundTrip(request)
	requestBuffer.Release()
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, E.New("unexpected status: ", response.Status)
	}
	var responseMessage mDNS.Msg
	if response.ContentLength > 0 {
		responseBuffer := buf.NewSize(int(response.ContentLength))
		defer responseBuffer.Release()
		_, err = responseBuffer.ReadFullFrom(response.Body, int(response.ContentLength))
		if err != nil {
			return nil, err
		}
		err = responseMessage.Unpack(responseBuffer.Bytes())
	} else {
		rawMessage, err = io.ReadAll(response.Body)
		if err != nil {
			return nil, err
		}
		err = responseMessage.Unpack(rawMessage)
	}
	if err != nil {
		return nil, err
	}
	return &responseMessage, nil
}

func (t *HTTP3Transport) ExchangeAsync(ctx context.Context, message *mDNS.Msg, callback func(response *mDNS.Msg, err error)) {
	go func() {
		callback(t.Exchange(ctx, message))
	}()
}

func (t *HTTP3Transport) DNSInfo() adapter.DNSServerInfo {
	info := t.TransportAdapter.DNSInfo()
	info.Address = "https://" + t.serverAddr.String() + t.destination.EscapedPath()
	return info
}
