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

// TestDialerCredentialsAfterRedirect proves that only the receiver of the first request gets a Proxy-Authorization
// field. A redirect can lead to a request with another proxy or without one. The function for the proxy adds another
// value in small letters to each request, and nobody else gets that one either. It finds the spelling of the
// application.
func TestDialerCredentialsAfterRedirect(t *testing.T) {
	t.Parallel()

	const field = "Basic secret"

	first := &url.URL{Scheme: "http", Host: "first.example.com"}
	second := &url.URL{Scheme: "http", Host: "second.example.com"}

	// The server redirects every request but the last one.
	for name, test := range map[string]struct {
		// ways holds the proxy of each request, or nil for none.
		ways []*url.URL
		// tunnels holds the fields that the proxies get, and requests those that the server gets.
		tunnels, requests []string
	}{
		"same proxy":     {[]*url.URL{first, first}, []string{field, field}, []string{"", ""}},
		"another proxy":  {[]*url.URL{first, second, first}, []string{field, "", field}, []string{"", "", ""}},
		"proxy at first": {[]*url.URL{first, nil}, []string{field}, []string{"", ""}},
		"proxy later":    {[]*url.URL{nil, first, nil}, []string{""}, []string{field, "", field}},
		"no proxy":       {[]*url.URL{nil, nil}, []string{}, []string{field, field}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var requests []string

				server := httptest.NewTestServer(t, http.HandlerFunc(
					func(writer http.ResponseWriter, request *http.Request) {
						requests = append(requests, request.Header.Get("Proxy-Authorization"))

						if len(requests) < len(test.ways) {
							http.Redirect(writer, request, "/", http.StatusFound)

							return
						}

						writer.WriteHeader(http.StatusNotFound)
					},
				))
				handler, opened := relay(t, server)
				direct := settings(t, server, "")
				transport := settings(t, httptest.NewTestServer(t, handler), "")
				proxied := transport.DialContext
				asked := 0

				transport.Proxy = func(request *http.Request) (*url.URL, error) {
					asked++
					assert.Contains(t, request.Header, "PROXY-AUTHORIZATION")
					request.Header["proxy-authorization"] = []string{"Basic added"}

					return test.ways[asked-1], nil
				}
				transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					if address == "example.com:80" {
						return direct.DialContext(ctx, network, address)
					}

					return proxied(ctx, network, address)
				}

				_, err := Dialer("ws://example.com/mqtt", Options{
					Header:     http.Header{"PROXY-AUTHORIZATION": {field}},
					HTTPClient: &http.Client{Transport: transport},
				})(t.Context(), "", "")
				require.EqualError(t, err, "server refused the WebSocket connection: 404 Not Found")

				tunnels := make([]string, 0, len(test.tunnels))

				for range test.tunnels {
					tunnels = append(tunnels, (<-opened).Header.Get("Proxy-Authorization"))
				}

				assert.Empty(t, opened)
				assert.Equal(t, test.tunnels, tunnels)
				assert.Equal(t, test.requests, requests)
			})
		})
	}
}

// TestBind proves that the server is the same receiver with a SOCKS proxy and without one.
func TestBind(t *testing.T) {
	t.Parallel()

	settings := new(http.Transport)
	direct, socks := role{settings: settings}, role{settings: settings, proxy: "socks5://proxy.example.com"}
	tunnel := role{settings: settings, proxy: "http://proxy.example.com", tunnel: true}

	// Each case has the roles of two requests of an attempt.
	for name, test := range map[string]struct {
		// first and second are the roles.
		first, second role
		// kept is whether the second request has the field.
		kept bool
	}{
		"SOCKS later":    {direct, socks, true},
		"SOCKS at first": {socks, direct, true},
		"HTTP to SOCKS":  {tunnel, socks, false},
		"SOCKS to HTTP":  {socks, tunnel, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.com", nil)
			request.Header.Set("Proxy-Authorization", "Basic secret")

			attempt := new(upgrade)
			assert.Equal(t, request.Header, attempt.bind(request, test.first).Header)
			assert.Equal(t, test.kept, attempt.bind(request, test.second).Header.Get("Proxy-Authorization") != "")
			assert.Equal(t, http.Header{"Proxy-Authorization": {"Basic secret"}}, request.Header)
		})
	}
}

// TestSendAsItIs proves which requests go to the transport of the application itself.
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
			_, err := (&upgrade{transport: transport}).send(request) //nolint:bodyclose // There is no answer.
			require.ErrorIs(t, err, errStub)
		})
	}
}

// TestSendKeepsTheRequest proves that the caller finds its request as it was, with the password for the proxy.
func TestSendKeepsTheRequest(t *testing.T) {
	t.Parallel()

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.com", nil)
	request.Header.Set("Proxy-Authorization", "Basic secret")

	transport := &http.Transport{
		Proxy:       http.ProxyURL(&url.URL{Scheme: "http", Host: "proxy.example.com"}),
		DialContext: func(context.Context, string, string) (net.Conn, error) { return nil, errStub },
	}
	_, err := (&upgrade{transport: transport}).send(request) //nolint:bodyclose // There is no answer.
	require.ErrorIs(t, err, errStub)
	assert.Equal(t, http.Header{"Proxy-Authorization": {"Basic secret"}}, request.Header)
}

// TestDialerOtherTransport proves that the error of a transport that is not an [*http.Transport] stays as it is, also
// when it wraps one and quotes the answer.
func TestDialerOtherTransport(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := httptest.NewTestServer(t, say(t, "quoted\r\n")).Client()
		client.Transport = wrapping{client.Transport}

		_, err := Dialer("ws://example.com", Options{HTTPClient: client})(t.Context(), "", "")
		require.ErrorContains(t, err, "quoted")
	})
}
