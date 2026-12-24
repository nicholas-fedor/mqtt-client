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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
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

		_, err := tunneled(t.Context(), transport)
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

		conn, err := tunneled(t.Context(), transport)
		require.NoError(t, err)
		require.NoError(t, (<-conns).CloseNow())
		_ = conn.Close()
	})
}

// TestDialerKeepsTheProxy proves that the client asks for the proxy of a request once, and uses the answer.
func TestDialerKeepsTheProxy(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// proxy is the first choice.
		proxy *url.URL
		// address is what the client dials, and text what it sends first.
		address, text string
	}{
		"none":             {nil, "example.com:80", "GET /mqtt HTTP/1.1\r\n"},
		"SOCKS":            {&url.URL{Scheme: "socks5", Host: "proxy.example.com"}, "proxy.example.com:1080", "\x05\x01\x00"},
		"SOCKS with names": {&url.URL{Scheme: "socks5h", Host: "proxy.example.com"}, "proxy.example.com:1080", "\x05\x01\x00"},
		"HTTP": {
			&url.URL{Scheme: "http", Host: "proxy.example.com"}, "proxy.example.com:80",
			"CONNECT example.com:80 HTTP/1.1\r\n",
		},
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

				_, err := tunneled(t.Context(), &http.Transport{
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

// TestDialerSharesTheLimit proves that the limit of a transport for the connections to a host counts the attempts of all
// dial functions that use it. Each attempt takes a second.
func TestDialerSharesTheLimit(t *testing.T) {
	t.Parallel()

	const attempts = 3

	proxy := &url.URL{Scheme: "http", Host: "proxy.example.com"}

	for name, test := range map[string]struct {
		// proxy is what the function of the application returns.
		proxy *url.URL
		// limit is the limit of the transport, and want how long the attempts take together.
		limit int
		want  time.Duration
	}{
		"no proxy, no limit": {nil, 0, time.Second},
		"no proxy":           {nil, 1, attempts * time.Second},
		"tunnel, no limit":   {proxy, 0, time.Second},
		"tunnel":             {proxy, 1, attempts * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t, "mqtt")
				far := server

				if test.proxy != nil {
					handler, _ := relay(t, server)
					far = httptest.NewTestServer(t, handler)
				}

				transport := settings(t, far, "")
				transport.Proxy = http.ProxyURL(test.proxy)
				transport.MaxConnsPerHost = test.limit
				dial := transport.DialContext
				transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					time.Sleep(time.Second)

					return dial(ctx, network, address)
				}

				begin := time.Now()
				opened := make(chan net.Conn, attempts)

				for range attempts {
					go func() {
						conn, err := tunneled(t.Context(), transport)
						assert.NoError(t, err)

						opened <- conn
					}()
				}

				for range attempts {
					<-requests

					defer func(broker *websocket.Conn) { _ = broker.CloseNow() }(<-conns)
				}

				for range attempts {
					defer func(conn net.Conn) { _ = conn.Close() }(<-opened)
				}

				assert.Equal(t, test.want, time.Since(begin))

				shared.mu.Lock()
				defer shared.mu.Unlock()

				assert.NotContains(t, shared.used, transport)
			})
		})
	}
}

// TestDialerLimitsUntilTheAnswerEnds proves that a connection counts for the limit of the transport until the client has
// read the answer of a server that refuses. The answer takes a second.
func TestDialerLimitsUntilTheAnswerEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		transport := settings(t, httptest.NewTestServer(t, http.HandlerFunc(
			func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(http.StatusServiceUnavailable)
				assert.NoError(t, http.NewResponseController(writer).Flush())
				time.Sleep(time.Second)
			},
		)), "")
		transport.Proxy = http.ProxyURL(nil)
		transport.MaxConnsPerHost = 1
		begin := time.Now()
		dials := make(chan time.Duration, 2)
		dial := transport.DialContext
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			dials <- time.Since(begin)

			return dial(ctx, network, address)
		}

		var attempts sync.WaitGroup

		for range 2 {
			attempts.Go(func() {
				_, err := tunneled(t.Context(), transport)
				assert.EqualError(t, err, "server refused the WebSocket connection: 503 Service Unavailable")
			})
			synctest.Wait()
		}

		attempts.Wait()
		assert.Zero(t, <-dials)
		assert.Equal(t, time.Second, <-dials)

		shared.mu.Lock()
		defer shared.mu.Unlock()

		assert.NotContains(t, shared.used, transport)
	})
}

// TestDialerSharesNoConnection proves that an attempt that waits does not get the connection of another one, which can go
// through another proxy.
func TestDialerSharesNoConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			time.Sleep(time.Second)
			writer.WriteHeader(http.StatusServiceUnavailable)
		}))
		handler, tunnels := relay(t, server)
		transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
		transport.MaxConnsPerHost = 1

		var attempts sync.WaitGroup

		for range 2 {
			attempts.Go(func() {
				_, err := tunneled(t.Context(), transport)
				assert.EqualError(t, err, "server refused the WebSocket connection: 503 Service Unavailable")
			})
		}

		attempts.Wait()
		assert.Len(t, tunnels, 2)
	})
}

// TestDialerEndsTheDial proves that a dial ends with its attempt. It would keep its place in the limit of the transport
// otherwise, and the next attempt could not dial.
func TestDialerEndsTheDial(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// proxy is what the function of the application returns.
		proxy *url.URL
		// silent is whether the dial succeeds and the other side does not answer. The dial takes for ever otherwise.
		silent bool
	}{
		"no proxy":     {nil, false},
		"SOCKS":        {&url.URL{Scheme: "socks5", Host: "proxy.example.com"}, false},
		"silent SOCKS": {&url.URL{Scheme: "socks5", Host: "proxy.example.com"}, true},
		"HTTP":         {&url.URL{Scheme: "http", Host: "proxy.example.com"}, false},
		"silent HTTP":  {&url.URL{Scheme: "http", Host: "proxy.example.com"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				ends := make(chan time.Duration, 2)
				transport := &http.Transport{
					Proxy:           http.ProxyURL(test.proxy),
					MaxConnsPerHost: 1,
					DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
						conn, far := net.Pipe()

						go func() {
							_, _ = io.Copy(io.Discard, far)

							ends <- time.Since(begin)
						}()

						if test.silent {
							return conn, nil
						}

						<-ctx.Done()

						_ = conn.Close()

						return nil, ctx.Err()
					},
				}

				for _, limit := range []time.Duration{time.Second, time.Minute / 2} {
					go func() {
						ctx, cancel := context.WithTimeout(t.Context(), limit)
						defer cancel()

						_, err := tunneled(ctx, transport)
						assert.ErrorIs(t, err, context.DeadlineExceeded)
					}()

					synctest.Wait()
				}

				assert.Equal(t, time.Second, <-ends)
				assert.Equal(t, time.Minute/2, <-ends)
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

	for name, test := range map[string]struct {
		// transport is that of the application.
		transport http.RoundTripper
		// address is the URL of the request.
		address string
	}{
		"other transport": {
			struct{ http.RoundTripper }{&http.Transport{Proxy: proxy, DialContext: dial}}, "http://example.com",
		},
		"no function": {&http.Transport{DialContext: dial}, "http://example.com"},
		"TLS":         {&http.Transport{Proxy: proxy, DialContext: dial}, "https://example.com"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			request := httptest.NewRequestWithContext(ctx, http.MethodGet, test.address, nil)
			_, err := send(test.transport, request) //nolint:bodyclose // There is no answer.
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
