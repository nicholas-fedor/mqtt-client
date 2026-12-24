// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDialerTunnelRedirect proves that each request of an attempt gets a tunnel, and that none stays open.
func TestDialerTunnelRedirect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := httptest.NewTestServer(t, http.RedirectHandler("ws://other.example.com:8080/", http.StatusFound))
		handler, tunnels := relay(t, server)
		transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
		open := count(transport)

		_, err := reach(t.Context(), "ws", transport)
		require.ErrorIs(t, err, errRedirects)
		assert.Len(t, tunnels, maxRequests)
		assert.Equal(t, "example.com:80", (<-tunnels).Host)
		assert.Equal(t, "other.example.com:8080", (<-tunnels).Host)

		synctest.Wait()
		assert.Zero(t, open.Load())
	})
}

// TestDialerTunnelProtocols proves that the request in a tunnel uses HTTP/1.1, whatever the transport allows.
func TestDialerTunnelProtocols(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t, "mqtt")
		handler, _ := relay(t, server)
		transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
		transport.Protocols = new(http.Protocols)
		transport.Protocols.SetUnencryptedHTTP2(true)

		conn, err := reach(t.Context(), "ws", transport)
		require.NoError(t, err)
		require.NoError(t, (<-conns).CloseNow())
		_ = conn.Close()
	})
}

// TestDialerKeepsTheProxy proves that the client asks for the proxy of a request once, and uses the answer.
func TestDialerKeepsTheProxy(t *testing.T) {
	t.Parallel()

	tunnel := &url.URL{Scheme: "http", Host: "proxy.example.com"}
	socks := &url.URL{Scheme: "socks5", Host: "proxy.example.com"}
	names := &url.URL{Scheme: "socks5h", Host: "proxy.example.com"}

	// The cases cover each kind of proxy, with TLS to the server and without.
	for name, test := range map[string]struct {
		// scheme is that of the URL.
		scheme string
		// proxy is the first choice.
		proxy *url.URL
		// address is what the client dials, and text what it sends first.
		address, text string
	}{
		"none":             {"ws", nil, "example.com:80", "GET /mqtt HTTP/1.1\r\n"},
		"none, TLS":        {"wss", nil, "example.com:443", "\x16\x03"},
		"SOCKS":            {"ws", socks, "proxy.example.com:1080", "\x05\x01\x00"},
		"SOCKS, TLS":       {"wss", socks, "proxy.example.com:1080", "\x05\x01\x00"},
		"SOCKS with names": {"ws", names, "proxy.example.com:1080", "\x05\x01\x00"},
		"HTTP":             {"ws", tunnel, "proxy.example.com:80", "CONNECT example.com:80 HTTP/1.1\r\n"},
		"HTTP, TLS":        {"wss", tunnel, "proxy.example.com:80", "CONNECT example.com:443 HTTP/1.1\r\n"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				asked := 0
				conn, far := net.Pipe()
				sent := make(chan string, 1)

				go func() {
					text := make([]byte, len(test.text))
					_, err := io.ReadFull(far, text)
					assert.NoError(t, err)

					sent <- string(text)

					_ = far.Close()
				}()

				_, err := reach(t.Context(), test.scheme, &http.Transport{
					Proxy: func(*http.Request) (*url.URL, error) {
						asked++

						return test.proxy, nil
					},
					DialContext: func(_ context.Context, _, address string) (net.Conn, error) {
						assert.Equal(t, test.address, address)

						return conn, nil
					},
				})
				require.Error(t, err)
				assert.Equal(t, test.text, <-sent)
				assert.Equal(t, 1, asked)
			})
		})
	}
}

// TestDialerOwnTLS proves that a function of the application that dials with TLS applies to a server without a proxy,
// and that it never leads past a proxy.
func TestDialerOwnTLS(t *testing.T) {
	t.Parallel()

	// An empty URL still stands for a proxy. An application gets one when it parses an empty setting.
	for name, test := range map[string]struct {
		// proxy is what the function of the application returns.
		proxy *url.URL
		// dials is how often the client dials with TLS.
		dials int
		// want is the error, or nil. The dial without TLS always fails.
		want error
	}{
		"no proxy":  {nil, 1, nil},
		"empty URL": {new(url.URL), 0, errStub},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t, "mqtt")
				transport := settings(t, server, "")
				transport.Proxy = http.ProxyURL(test.proxy)
				transport.DialContext = func(context.Context, string, string) (net.Conn, error) { return nil, errStub }

				dials := 0
				dial := transport.DialTLSContext
				transport.DialTLSContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					dials++

					return dial(ctx, network, address)
				}

				conn, err := reach(t.Context(), "wss", transport)
				require.ErrorIs(t, err, test.want)
				assert.Equal(t, test.dials, dials)

				if test.want != nil {
					return
				}

				assert.NotNil(t, (<-requests).TLS)
				require.NoError(t, (<-conns).CloseNow())
				_ = conn.Close()
			})
		})
	}
}

// TestSendAsItIs proves which requests go to the transport of the application as they are.
func TestSendAsItIs(t *testing.T) {
	t.Parallel()

	proxy := http.ProxyURL(nil)
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		// A copy of the transport would dial with the context of the request.
		_, limited := ctx.Deadline()
		assert.False(t, limited)

		return nil, errStub
	}

	// The module does not know the proxy of these transports.
	for name, transport := range map[string]http.RoundTripper{
		"other transport": struct{ http.RoundTripper }{&http.Transport{Proxy: proxy, DialContext: dial}},
		"no function":     &http.Transport{DialContext: dial},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			request := httptest.NewRequestWithContext(ctx, http.MethodGet, "http://example.com", nil)
			_, err := send(transport, request) //nolint:bodyclose // There is no answer.
			require.ErrorIs(t, err, errStub)
		})
	}
}

// TestSendKeepsTheRequest proves that the caller finds its request as it was, with the password for the proxy.
func TestSendKeepsTheRequest(t *testing.T) {
	t.Parallel()

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.com", nil)
	request.Header.Set("Proxy-Authorization", "Basic secret")

	//nolint:bodyclose // There is no answer.
	_, err := send(&http.Transport{
		Proxy:       http.ProxyURL(&url.URL{Scheme: "http", Host: "proxy.example.com"}),
		DialContext: func(context.Context, string, string) (net.Conn, error) { return nil, errStub },
	}, request)
	require.ErrorIs(t, err, errStub)
	assert.Equal(t, http.Header{"Proxy-Authorization": {"Basic secret"}}, request.Header)
}
