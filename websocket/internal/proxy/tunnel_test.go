// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTunnel proves that a connection goes through a tunnel of the proxy, with TLS or without. The server does
// not see the password for the proxy, and the end of the attempt does not end the connection.
func TestTunnel(t *testing.T) {
	t.Parallel()

	// Each scheme has the address that the client asks the proxy for.
	for scheme, target := range map[string]string{"ws": "example.com:80", "wss": "example.com:443"} {
		t.Run(scheme, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t)
				handler, tunnels := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), "http://user:secret@proxy.example.com")
				transport.ProxyConnectHeader = http.Header{"X-Added": {"value"}}

				ctx, cancel := context.WithCancel(t.Context())
				conn, err := reach(ctx, scheme, transport)
				require.NoError(t, err)

				broker := <-conns

				cancel()
				synctest.Wait()

				tunnel, request := <-tunnels, <-requests
				assert.Equal(t, http.MethodConnect, tunnel.Method)
				assert.Equal(t, target, tunnel.RequestURI)
				assert.Equal(t, target, tunnel.Host)
				assert.Equal(t, "Basic dXNlcjpzZWNyZXQ=", tunnel.Header.Get("Proxy-Authorization"))
				assert.Equal(t, "value", tunnel.Header.Get("X-Added"))
				assert.Equal(t, http.Header{"X-Added": {"value"}}, transport.ProxyConnectHeader)
				assert.Equal(t, "/mqtt", request.RequestURI)
				assert.Equal(t, scheme == "wss", request.TLS != nil)
				assert.Empty(t, request.Header.Get("Proxy-Authorization"))
				assert.Empty(t, request.Header.Get("X-Added"))

				require.NoError(t, broker.Write(t.Context(), websocket.MessageBinary, []byte("data")))

				data := make([]byte, 4)
				_, err = io.ReadFull(conn, data)
				require.NoError(t, err)
				assert.Equal(t, "data", string(data))

				require.NoError(t, broker.CloseNow())
				_ = conn.Close()
			})
		})
	}
}

// TestTunnelFunctions proves that the functions of the application for proxies take effect, and that their errors
// end the attempt.
func TestTunnelFunctions(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*http.Transport){
		"proxy": func(transport *http.Transport) {
			transport.Proxy = func(*http.Request) (*url.URL, error) { return nil, errStub }
		},
		"header": func(transport *http.Transport) {
			transport.GetProxyConnectHeader = func(context.Context, *url.URL, string) (http.Header, error) {
				return nil, errStub
			}
		},
		"answer": func(transport *http.Transport) {
			transport.OnProxyConnectResponse = func(
				_ context.Context, proxy *url.URL, request *http.Request, response *http.Response,
			) error {
				assert.Equal(t, "proxy.example.com", proxy.Host)
				assert.Equal(t, "example.com:80", request.Host)
				assert.Equal(t, http.StatusNoContent, response.StatusCode)

				return errStub
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, _, _ := serve(t)
				handler, _ := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
				change(transport)

				_, err := reach(t.Context(), "ws", transport)
				require.ErrorIs(t, err, errStub)
			})
		})
	}
}

// TestTunnelHeader proves that the fields of the function take the place of the fixed ones. The proxy still gets
// one Host field, which names the server.
func TestTunnelHeader(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t)
		handler, tunnels := relay(t, server)
		transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
		transport.ProxyConnectHeader = http.Header{"X-Fixed": {"value"}}
		transport.GetProxyConnectHeader = func(_ context.Context, proxy *url.URL, target string) (http.Header, error) {
			return http.Header{"X-Proxy": {proxy.Host}, "X-Target": {target}, "host": {"other.example.com"}}, nil
		}

		conn, err := reach(t.Context(), "ws", transport)
		require.NoError(t, err)

		request := <-tunnels
		header := request.Header
		assert.Equal(t, "example.com:80", request.Host)
		assert.Equal(t, "proxy.example.com", header.Get("X-Proxy"))
		assert.Equal(t, "example.com:80", header.Get("X-Target"))
		assert.Empty(t, header.Get("X-Fixed"))
		assert.Empty(t, header.Get("Proxy-Authorization"))

		require.NoError(t, (<-conns).CloseNow())
		_ = conn.Close()
	})
}

// TestTunnelCredentials proves that only the proxy gets the password for it from the fields of the request, in
// any spelling. The settings for the proxy come first.
func TestTunnelCredentials(t *testing.T) {
	t.Parallel()

	usual := http.Header{"Proxy-Authorization": {"Basic usual"}}
	small := http.Header{"proxy-authorization": {"Basic small"}}
	mixed := http.Header{"Proxy-Authorization": {""}, "proxy-authorization": {"Basic small"}}
	empty := http.Header{"Proxy-Authorization": {""}, "proxy-authorization": {""}}

	for name, test := range map[string]struct {
		// proxy is the URL of the proxy.
		proxy string
		// request holds the fields of the request, and fixed those of the transport for the proxy.
		request, fixed http.Header
		// want holds the values that the proxy gets.
		want []string
	}{
		"request":                  {"http://proxy.example.com", usual, nil, []string{"Basic usual"}},
		"request in small letters": {"http://proxy.example.com", small, nil, []string{"Basic small"}},
		"request without a value":  {"http://proxy.example.com", http.Header{"proxy-authorization": {}}, nil, nil},
		"fields":                   {"http://proxy.example.com", small, usual, []string{"Basic usual"}},
		"fields in small letters":  {"http://proxy.example.com", usual, small, []string{"Basic small"}},
		"request, usual one empty": {"http://proxy.example.com", mixed, nil, []string{"Basic small"}},
		"fields, usual one empty":  {"http://proxy.example.com", usual, mixed, []string{"Basic small"}},
		"only empty values":        {"http://proxy.example.com", empty, empty, nil},
		"URL": {
			"http://user:secret@proxy.example.com", usual, small, []string{"Basic dXNlcjpzZWNyZXQ="},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t)
				handler, tunnels := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), test.proxy)
				transport.ProxyConnectHeader = test.fixed

				conn, err := reachWith(t.Context(), "ws", transport, test.request)
				require.NoError(t, err)
				assert.Equal(t, test.want, (<-tunnels).Header.Values("Proxy-Authorization"))
				assert.Empty(t, (<-requests).Header.Values("Proxy-Authorization"))
				require.NoError(t, (<-conns).CloseNow())
				_ = conn.Close()
			})
		})
	}
}

// TestTunnelTimeout proves that a proxy that does not answer costs no connection after the end of the attempt.
func TestTunnelTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		left := make(chan struct{})
		proxy := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			<-request.Context().Done()
			close(left)
		}))

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		begin := time.Now()
		_, err := reach(ctx, "ws", settings(t, proxy, "http://proxy.example.com"))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 10*time.Second, time.Since(begin))
		assert.False(t, Decides(err))

		<-left

		assert.Equal(t, 10*time.Second, time.Since(begin))
	})
}

// TestTunnelSilent proves that a proxy that does not answer ends an attempt without a limit of its own.
func TestTunnelSilent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		proxy := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			<-request.Context().Done()
		}))
		transport := settings(t, proxy, "http://proxy.example.com")
		open := count(transport)
		begin := time.Now()

		_, err := reach(t.Context(), "ws", transport)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "the proxy")
		assert.Equal(t, time.Minute, time.Since(begin))
		assert.False(t, Decides(err))
		assert.Zero(t, open.Load())
	})
}

// TestTunnelBroken proves that another attempt follows when the connection to the proxy fails.
func TestTunnelBroken(t *testing.T) {
	t.Parallel()

	hangUp := func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }
	agree := func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusOK) }
	ramble := func(writer http.ResponseWriter, _ *http.Request) {
		for range 2 << 10 {
			writer.Header().Add("X-Long", strings.Repeat("a", 1<<10))
		}
	}

	for name, test := range map[string]struct {
		// answer is the handler of the proxy.
		answer http.HandlerFunc
		// change changes the transport.
		change func(*http.Transport)
		// want is the error.
		want error
	}{
		"no connection": {agree, func(transport *http.Transport) {
			transport.DialContext = func(context.Context, string, string) (net.Conn, error) { return nil, errStub }
			//nolint:staticcheck // Applications can still set this function.
			transport.Dial = func(string, string) (net.Conn, error) { panic("takes no context") }
		}, errStub},
		"closed at once": {agree, func(transport *http.Transport) {
			transport.DialContext = func(context.Context, string, string) (net.Conn, error) {
				conn, _ := net.Pipe()
				_ = conn.Close()

				return conn, nil
			}
		}, io.ErrClosedPipe},
		"no answer":   {hangUp, func(*http.Transport) {}, io.ErrUnexpectedEOF},
		"no HTTP":     {say(t, "HTTP/1.1 200 OK\r\nX-Echo hidden\r\n\r\n"), func(*http.Transport) {}, errAnswer},
		"long answer": {ramble, func(*http.Transport) {}, io.ErrUnexpectedEOF},
		"own limit": {agree, func(transport *http.Transport) {
			transport.MaxResponseHeaderBytes = int64(len("HTTP/1.1 200 OK\r\n"))
		}, io.ErrUnexpectedEOF},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				transport := settings(t, httptest.NewTestServer(t, test.answer), "http://user:hidden@proxy.example.com")
				test.change(transport)
				open := count(transport)

				_, err := reach(t.Context(), "ws", transport)
				require.ErrorIs(t, err, test.want)
				require.ErrorContains(t, err, "the proxy")
				assert.False(t, Decides(err))
				assert.NotContains(t, err.Error(), "hidden")
				assert.Zero(t, open.Load())
			})
		})
	}
}

// TestTunnelRefused proves that the caller of the package supplies the error for a refusal, that an interim answer is
// none, and that the connection to the proxy closes.
func TestTunnelRefused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		proxy := httptest.NewTestServer(t, say(t, "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 502 No\r\n\r\n"))
		transport := settings(t, proxy, "http://proxy.example.com")
		open := count(transport)

		_, err := reach(t.Context(), "ws", transport)
		require.ErrorIs(t, err, refused(http.StatusBadGateway))
		assert.Zero(t, open.Load())
	})
}
