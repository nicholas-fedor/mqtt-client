// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"errors"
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

// relay returns the handler of a proxy that only knows tunnels, and the requests that it gets. Each tunnel leads to the
// same server. An interim answer comes before the final one.
func relay(t *testing.T, server *httptest.Server) (http.Handler, <-chan *http.Request) {
	t.Helper()

	requests := make(chan *http.Request, maxRequests)
	inside, ok := server.Client().Transport.(*http.Transport)
	require.True(t, ok)

	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request

		far, err := inside.DialContext(request.Context(), "tcp", request.Host)
		if !assert.NoError(t, err) {
			return
		}

		near, _, err := http.NewResponseController(writer).Hijack()
		if !assert.NoError(t, err) {
			return
		}

		_, err = io.WriteString(near, "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 204 Tunnel\r\n\r\n")
		assert.NoError(t, err)

		go func() {
			_, _ = io.Copy(far, near)
			_ = far.Close()
		}()

		_, _ = io.Copy(near, far)
		_ = near.Close()
	}), requests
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

// tunneled connects to a server without TLS.
func tunneled(ctx context.Context, transport *http.Transport) (net.Conn, error) {
	return Dialer("ws://example.com/mqtt", Options{HTTPClient: &http.Client{Transport: transport}})(ctx, "", "")
}

// TestDialerTunnel proves that a connection without TLS goes through a tunnel of the proxy. The server does not see the
// password for the proxy, and the end of the attempt does not end the connection.
func TestDialerTunnel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, requests, conns := serve(t, "mqtt")
		handler, tunnels := relay(t, server)
		transport := settings(t, httptest.NewTestServer(t, handler), "http://user:secret@proxy.example.com")
		transport.ProxyConnectHeader = http.Header{"X-Added": {"value"}}

		ctx, cancel := context.WithCancel(t.Context())
		conn, err := tunneled(ctx, transport)
		require.NoError(t, err)

		broker := <-conns

		cancel()
		synctest.Wait()

		tunnel, request := <-tunnels, <-requests
		assert.Equal(t, http.MethodConnect, tunnel.Method)
		assert.Equal(t, "example.com:80", tunnel.RequestURI)
		assert.Equal(t, "example.com:80", tunnel.Host)
		assert.Equal(t, "Basic dXNlcjpzZWNyZXQ=", tunnel.Header.Get("Proxy-Authorization"))
		assert.Equal(t, "value", tunnel.Header.Get("X-Added"))
		assert.Equal(t, http.Header{"X-Added": {"value"}}, transport.ProxyConnectHeader)
		assert.Equal(t, "/mqtt", request.RequestURI)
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
}

// TestDialerTunnelRefused proves that the answer of a proxy decides whether another attempt follows, and that the error
// tells the proxy from the server.
func TestDialerTunnelRefused(t *testing.T) {
	t.Parallel()

	for code, test := range map[int]struct {
		// text is the end of the error.
		text string
		// permanent is whether the client gives up.
		permanent bool
	}{
		http.StatusFound:             {"302 Found", true},
		http.StatusProxyAuthRequired: {"407 Proxy Authentication Required", true},
		http.StatusBadGateway:        {"502 Bad Gateway", false},
	} {
		t.Run(test.text, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				proxy := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
					writer.WriteHeader(code)
				}))

				transport := settings(t, proxy, "http://proxy.example.com")
				open := count(transport)

				_, err := tunneled(t.Context(), transport)
				require.EqualError(t, err, "HTTP request: proxy refused the tunnel: "+test.text)
				assert.Equal(t, test.permanent, isPermanent(err))
				assert.Zero(t, open.Load())

				answer, ok := errors.AsType[*StatusError](err)
				require.True(t, ok)
				assert.Equal(t, code, answer.Code)
			})
		})
	}
}

// TestDialerTunnelFunctions proves that the functions of the application for proxies take effect, and that their errors
// end the attempt.
func TestDialerTunnelFunctions(t *testing.T) {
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
				server, _, _ := serve(t, "mqtt")
				handler, _ := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
				change(transport)

				_, err := tunneled(t.Context(), transport)
				require.ErrorIs(t, err, errStub)
			})
		})
	}
}

// TestDialerTunnelHeader proves that the fields of the function take the place of the fixed ones.
func TestDialerTunnelHeader(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t, "mqtt")
		handler, tunnels := relay(t, server)
		transport := settings(t, httptest.NewTestServer(t, handler), "http://proxy.example.com")
		transport.ProxyConnectHeader = http.Header{"X-Fixed": {"value"}}
		transport.GetProxyConnectHeader = func(_ context.Context, proxy *url.URL, target string) (http.Header, error) {
			return http.Header{"X-Proxy": {proxy.Host}, "X-Target": {target}}, nil
		}

		conn, err := tunneled(t.Context(), transport)
		require.NoError(t, err)

		header := (<-tunnels).Header
		assert.Equal(t, "proxy.example.com", header.Get("X-Proxy"))
		assert.Equal(t, "example.com:80", header.Get("X-Target"))
		assert.Empty(t, header.Get("X-Fixed"))
		assert.Empty(t, header.Get("Proxy-Authorization"))

		require.NoError(t, (<-conns).CloseNow())
		_ = conn.Close()
	})
}

// TestDialerTunnelCredentials proves that only the proxy gets the password for it from the fields of the request, in
// any spelling. The settings for the proxy come first.
func TestDialerTunnelCredentials(t *testing.T) {
	t.Parallel()

	usual := http.Header{"Proxy-Authorization": {"Basic usual"}}
	small := http.Header{"proxy-authorization": {"Basic small"}}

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
		"URL":                      {"http://user:secret@proxy.example.com", usual, small, []string{"Basic dXNlcjpzZWNyZXQ="}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t, "mqtt")
				handler, tunnels := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), test.proxy)
				transport.ProxyConnectHeader = test.fixed

				conn, err := Dialer("ws://example.com/mqtt", Options{
					Header:     test.request,
					HTTPClient: &http.Client{Transport: transport},
				})(t.Context(), "", "")
				require.NoError(t, err)
				assert.Equal(t, test.want, (<-tunnels).Header.Values("Proxy-Authorization"))
				assert.Empty(t, (<-requests).Header.Values("Proxy-Authorization"))
				require.NoError(t, (<-conns).CloseNow())
				_ = conn.Close()
			})
		})
	}
}

// TestTakeCredentials proves that the usual spelling of the field comes first, whatever the order of the map.
func TestTakeCredentials(t *testing.T) {
	t.Parallel()

	for range 100 {
		header := http.Header{
			"Proxy-Authorization": {"Basic usual"}, "proxy-authorization": {"Basic small"}, "X-Other": {"value"},
		}
		require.Equal(t, "Basic usual", takeCredentials(header))
		require.Equal(t, http.Header{"X-Other": {"value"}}, header)
	}
}

// TestDialerTunnelTimeout proves that a proxy that does not answer costs no connection after the end of the attempt.
func TestDialerTunnelTimeout(t *testing.T) {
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
		_, err := tunneled(ctx, settings(t, proxy, "http://proxy.example.com"))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 10*time.Second, time.Since(begin))
		assert.False(t, isPermanent(err))

		<-left

		assert.Equal(t, 10*time.Second, time.Since(begin))
	})
}

// TestDialerTunnelSilent proves that a proxy that does not answer ends an attempt without a limit of its own.
func TestDialerTunnelSilent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		proxy := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			<-request.Context().Done()
		}))
		transport := settings(t, proxy, "http://proxy.example.com")
		open := count(transport)
		begin := time.Now()

		_, err := tunneled(t.Context(), transport)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "the proxy")
		assert.Equal(t, time.Minute, time.Since(begin))
		assert.False(t, isPermanent(err))
		assert.Zero(t, open.Load())
	})
}

// TestDialerTunnelBroken proves that another attempt follows when the connection to the proxy fails.
func TestDialerTunnelBroken(t *testing.T) {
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

				_, err := tunneled(t.Context(), transport)
				require.ErrorIs(t, err, test.want)
				require.ErrorContains(t, err, "the proxy")
				assert.False(t, isPermanent(err))
				assert.NotContains(t, err.Error(), "hidden")
				assert.Zero(t, open.Load())
			})
		})
	}
}
