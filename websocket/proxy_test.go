// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// counted is a network connection that counts as open until it closes.
type counted struct {
	net.Conn

	// closed runs at the first call of Close.
	closed func()
}

// Close closes the connection.
func (c *counted) Close() error {
	c.closed()

	return c.Conn.Close()
}

// count returns how many connections of a transport with a dial function are open.
func count(transport *http.Transport) *atomic.Int32 {
	open := new(atomic.Int32)
	dial := transport.DialContext

	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}

		open.Add(1)

		return &counted{Conn: conn, closed: sync.OnceFunc(func() { open.Add(-1) })}, nil
	}

	return open
}

// settings returns a transport that uses a proxy.
func settings(t *testing.T, proxy *httptest.Server, address string) *http.Transport {
	t.Helper()

	transport, ok := proxy.Client().Transport.(*http.Transport)
	require.True(t, ok)

	parsed, err := url.Parse(address)
	require.NoError(t, err)

	transport = transport.Clone()
	transport.Proxy = http.ProxyURL(parsed)

	return transport
}

// TestDialerTunnelAddress proves which address the client dials for the URL of a proxy. The transport has only the
// older dial function.
func TestDialerTunnelAddress(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// proxy is the URL of the proxy, and want the address.
		proxy, want string
	}{
		"http":         {"http://proxy.example.com", "proxy.example.com:80"},
		"https":        {"https://proxy.example.com", "proxy.example.com:443"},
		"no scheme":    {"//proxy.example.com", "proxy.example.com:80"},
		"IPv6":         {"http://[::1]:3128", "[::1]:3128"},
		"capitals":     {"http://Proxy.example.com", "Proxy.example.com:80"},
		"not in ASCII": {"http://bücher.example", "xn--bcher-kva.example:80"},
		"not valid":    {"http://my_bücher.example", "my_bücher.example:80"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			address, err := url.Parse(test.proxy)
			require.NoError(t, err)

			dialed := make(chan string, 1)

			_, err = reach(t.Context(), "ws", &http.Transport{
				Proxy: http.ProxyURL(address),
				//nolint:staticcheck // Applications can still set this function.
				Dial: func(network, address string) (net.Conn, error) {
					dialed <- network + " " + address

					return nil, errStub
				},
			})
			require.ErrorIs(t, err, errStub)
			assert.Equal(t, "tcp "+test.want, <-dialed)
		})
	}
}

// TestDialerTunnelOwnTLS proves that a function of the application that dials with TLS applies to a proxy with a URL of
// the scheme https, and only to that. The server behind the proxy uses TLS too.
func TestDialerTunnelOwnTLS(t *testing.T) {
	t.Parallel()

	keep := func(*http.Transport) {}
	older := func(transport *http.Transport) {
		dial := transport.DialTLSContext
		transport.DialTLSContext = nil
		//nolint:staticcheck // Applications can still set this function.
		transport.DialTLS = func(network, address string) (net.Conn, error) { return dial(t.Context(), network, address) }
	}

	// The function is the current one of the transport or the older one, for a proxy with TLS and one without.
	for name, test := range map[string]struct {
		// scheme is that of the URL of the proxy.
		scheme string
		// change changes the transport, which has a function of its own.
		change func(*http.Transport)
	}{
		"without TLS": {"http", keep}, "without TLS, older function": {"http", older},
		"with TLS": {"https", keep}, "with TLS, older function": {"https", older},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, _, conns := serve(t, "mqtt")
				handler, tunnels := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), test.scheme+"://proxy.example.com")
				require.NotNil(t, transport.DialTLSContext)
				test.change(transport)

				conn, err := reach(t.Context(), "wss", transport)
				require.NoError(t, err)
				assert.Equal(t, test.scheme == "https", (<-tunnels).TLS != nil)
				require.NoError(t, (<-conns).CloseNow())
				_ = conn.Close()
			})
		})
	}
}

// TestDialerTunnelSecureProxy proves that the settings for TLS apply to a proxy with a URL of the scheme https.
func TestDialerTunnelSecureProxy(t *testing.T) {
	t.Parallel()

	server, _, conns := serve(t, "mqtt")
	handler, tunnels := relay(t, server)
	proxy := httptest.NewUnstartedServer(handler)
	proxy.EnableHTTP2 = true
	proxy.StartTLS()
	t.Cleanup(proxy.Close)

	transport := settings(t, proxy, proxy.URL)
	transport.DialContext = nil
	transport.TLSClientConfig.NextProtos = []string{"h2", "http/1.1"}

	conn, err := reach(t.Context(), "ws", transport)
	require.NoError(t, err)

	tunnel := <-tunnels
	require.NotNil(t, tunnel.TLS)
	assert.Equal(t, 1, tunnel.ProtoMajor)
	assert.Empty(t, transport.TLSClientConfig.ServerName)
	require.NoError(t, (<-conns).CloseNow())
	_ = conn.Close()

	for name, config := range map[string]*tls.Config{
		"unknown authority": nil,
		"another name":      {RootCAs: transport.TLSClientConfig.RootCAs, ServerName: "other.invalid"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			changed := transport.Clone()
			changed.DialContext = new(net.Dialer).DialContext
			changed.TLSClientConfig = config
			open := count(changed)

			_, err := reach(t.Context(), "ws", changed)

			_, ok := errors.AsType[*tls.CertificateVerificationError](err)
			assert.True(t, ok, "%+v", err)
			assert.Zero(t, open.Load())
		})
	}
}

// TestDialerTunnelServerName proves which name the certificate of a proxy has to have.
func TestDialerTunnelServerName(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// host is that of the URL of the proxy, and own the name in the settings of the application for TLS.
		host, own string
		// want is the name that the proxy gets.
		want string
	}{
		"host":              {"proxy.example.com", "", "proxy.example.com"},
		"host not in ASCII": {"bücher.example", "", "xn--bcher-kva.example"},
		"own name":          {"bücher.example", "other.example.com", "other.example.com"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				conn, proxy := net.Pipe()
				names := make(chan string, 1)
				server := tls.Server(proxy, &tls.Config{
					GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
						names <- hello.ServerName

						return nil, errStub
					},
				})

				go func() {
					_ = server.HandshakeContext(t.Context())
					_ = proxy.Close()
				}()

				_, err := reach(t.Context(), "ws", &http.Transport{
					Proxy:           http.ProxyURL(&url.URL{Scheme: "https", Host: test.host}),
					DialContext:     func(context.Context, string, string) (net.Conn, error) { return conn, nil },
					TLSClientConfig: &tls.Config{ServerName: test.own},
				})
				require.ErrorContains(t, err, "TLS handshake")
				assert.Equal(t, test.want, <-names)
			})
		})
	}
}

// TestDialerTunnelHandshakeTimeout proves that the limit of the application for a TLS handshake applies to a proxy.
func TestDialerTunnelHandshakeTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, proxy := net.Pipe()
		address := &url.URL{Scheme: "https", Host: "proxy.example.com"}
		begin := time.Now()

		_, err := reach(t.Context(), "ws", &http.Transport{
			Proxy:               http.ProxyURL(address),
			DialContext:         func(context.Context, string, string) (net.Conn, error) { return conn, nil },
			TLSHandshakeTimeout: time.Second,
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, time.Second, time.Since(begin))
		assert.False(t, isPermanent(err))

		_, err = io.Copy(io.Discard, proxy)
		require.NoError(t, err)
	})
}
