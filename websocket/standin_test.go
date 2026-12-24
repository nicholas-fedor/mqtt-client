// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"fmt"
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

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// standInsFor returns how many stand-ins of a transport are in use.
func standInsFor(transport *http.Transport) int {
	shared.mu.Lock()
	defer shared.mu.Unlock()

	count := 0

	for part := range shared.used {
		if part.settings == transport {
			count++
		}
	}

	return count
}

// TestDialerSharesTheLimit proves that the limit of a transport for the connections to a host counts the attempts of
// all dial functions that use it. Each attempt takes a second.
func TestDialerSharesTheLimit(t *testing.T) {
	t.Parallel()

	const attempts = 3

	proxy := &url.URL{Scheme: "http", Host: "proxy.example.com"}
	proxies := new(atomic.Int32)

	// Without a limit the attempts run at the same time. The limit makes those with the same proxy wait for each other.
	for name, test := range map[string]struct {
		// proxy is the function of the application.
		proxy func(*http.Request) (*url.URL, error)
		// limit is the limit of the transport, and want how long the attempts take together.
		limit int
		want  time.Duration
	}{
		"no proxy, no limit": {http.ProxyURL(nil), 0, time.Second},
		"no proxy":           {http.ProxyURL(nil), 1, attempts * time.Second},
		"tunnel, no limit":   {http.ProxyURL(proxy), 0, time.Second},
		"tunnel":             {http.ProxyURL(proxy), 1, attempts * time.Second},
		"tunnels of several proxies": {func(*http.Request) (*url.URL, error) {
			return &url.URL{Scheme: "http", Host: fmt.Sprintf("proxy%d.example.com", proxies.Add(1))}, nil
		}, 1, time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t, "mqtt")
				far := server

				first, err := test.proxy(nil)
				require.NoError(t, err)

				if first != nil {
					handler, _ := relay(t, server)
					far = httptest.NewTestServer(t, handler)
				}

				transport := settings(t, far, "")
				transport.Proxy = test.proxy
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
						conn, err := reach(t.Context(), "ws", transport)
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

				assert.Zero(t, standInsFor(transport))
			})
		})
	}
}

// TestDialerLimitsUntilTheAnswerEnds proves that a connection counts for the limit of the transport until the client
// has read the answer of a server that refuses. The answer takes a second.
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
				_, err := reach(t.Context(), "ws", transport)
				assert.EqualError(t, err, "server refused the WebSocket connection: 503 Service Unavailable")
			})
			synctest.Wait()
		}

		attempts.Wait()
		assert.Zero(t, <-dials)
		assert.Equal(t, time.Second, <-dials)

		assert.Zero(t, standInsFor(transport))
	})
}

// TestDialerSharesNoConnection proves that an attempt that waits does not get the connection of another one, which can
// go through another proxy.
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
				_, err := reach(t.Context(), "ws", transport)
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

	tunnel := &url.URL{Scheme: "http", Host: "proxy.example.com"}
	socks := &url.URL{Scheme: "socks5", Host: "proxy.example.com"}

	// Each case hangs at a different step on the way to the server.
	for name, test := range map[string]struct {
		// scheme is that of the URL.
		scheme string
		// proxy is what the function of the application returns.
		proxy *url.URL
		// silent is whether the dial succeeds and the other side does not answer. The dial takes for ever otherwise.
		silent bool
	}{
		"no proxy":     {"ws", nil, false},
		"silent TLS":   {"wss", nil, true},
		"SOCKS":        {"ws", socks, false},
		"silent SOCKS": {"ws", socks, true},
		"HTTP":         {"ws", tunnel, false},
		"silent HTTP":  {"ws", tunnel, true},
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

						_, err := reach(ctx, test.scheme, transport)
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
