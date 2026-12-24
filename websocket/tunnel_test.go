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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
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

// TestDialerTunnelCredentials proves that only the proxy gets the password for it from the fields of the request, and
// that the settings for the proxy come first.
func TestDialerTunnelCredentials(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// proxy is the URL of the proxy.
		proxy string
		// fixed holds the fields of the transport for the proxy.
		fixed http.Header
		// want is the field that the proxy gets.
		want string
	}{
		"request": {"http://proxy.example.com", nil, "Basic request"},
		"fields":  {"http://proxy.example.com", http.Header{"Proxy-Authorization": {"Basic fixed"}}, "Basic fixed"},
		"URL":     {"http://user:secret@proxy.example.com", nil, "Basic dXNlcjpzZWNyZXQ="},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t, "mqtt")
				handler, tunnels := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), test.proxy)
				transport.ProxyConnectHeader = test.fixed

				conn, err := Dialer("ws://example.com/mqtt", Options{
					Header:     http.Header{"Proxy-Authorization": {"Basic request"}},
					HTTPClient: &http.Client{Transport: transport},
				})(t.Context(), "", "")
				require.NoError(t, err)
				assert.Equal(t, []string{test.want}, (<-tunnels).Header.Values("Proxy-Authorization"))
				assert.Empty(t, (<-requests).Header.Values("Proxy-Authorization"))
				require.NoError(t, (<-conns).CloseNow())
				_ = conn.Close()
			})
		})
	}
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

// TestTunnelAddress proves which address the client dials for the URL of a proxy. The transport has only the older dial
// function.
func TestTunnelAddress(t *testing.T) {
	t.Parallel()

	for proxy, want := range map[string]string{
		"http://proxy.example.com": "proxy.example.com:80", "https://proxy.example.com": "proxy.example.com:443",
		"//proxy.example.com": "proxy.example.com:80", "http://[::1]:3128": "[::1]:3128",
		"http://Proxy.example.com": "Proxy.example.com:80", "http://bücher.example": "xn--bcher-kva.example:80",
		// This name has no form in ASCII.
		"http://my_bücher.example": "my_bücher.example:80",
	} {
		address, err := url.Parse(proxy)
		require.NoError(t, err)

		dialed := make(chan string, 1)

		_, err = tunneled(t.Context(), &http.Transport{
			Proxy: http.ProxyURL(address),
			//nolint:staticcheck // Applications can still set this function.
			Dial: func(network, address string) (net.Conn, error) {
				dialed <- network + " " + address

				return nil, errStub
			},
		})
		require.ErrorIs(t, err, errStub, proxy)
		assert.Equal(t, "tcp "+want, <-dialed)
	}
}

// TestDialerTunnelOwnTLS proves that a function of the application that dials with TLS applies to a proxy with a URL of
// the scheme https, and only to that.
func TestDialerTunnelOwnTLS(t *testing.T) {
	t.Parallel()

	keep := func(*http.Transport) {}
	older := func(transport *http.Transport) {
		dial := transport.DialTLSContext
		transport.DialTLSContext = nil
		//nolint:staticcheck // Applications can still set this function.
		transport.DialTLS = func(network, address string) (net.Conn, error) { return dial(t.Context(), network, address) }
	}

	for name, test := range map[string]struct {
		// scheme is that of the URL of the proxy.
		scheme string
		// change changes the transport, which has a function of its own.
		change func(*http.Transport)
	}{
		"without TLS": {"http", keep}, "with TLS": {"https", keep}, "older function": {"https", older},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, _, conns := serve(t, "mqtt")
				handler, tunnels := relay(t, server)
				transport := settings(t, httptest.NewTestServer(t, handler), test.scheme+"://proxy.example.com")
				require.NotNil(t, transport.DialTLSContext)
				test.change(transport)

				conn, err := tunneled(t.Context(), transport)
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

	conn, err := tunneled(t.Context(), transport)
	require.NoError(t, err)

	tunnel := <-tunnels
	require.NotNil(t, tunnel.TLS)
	assert.Equal(t, 1, tunnel.ProtoMajor)
	assert.Empty(t, transport.TLSClientConfig.ServerName)
	require.NoError(t, (<-conns).CloseNow())
	_ = conn.Close()

	transport.DialContext = new(net.Dialer).DialContext
	open := count(transport)

	for name, config := range map[string]*tls.Config{
		"unknown authority": nil,
		"another name":      {RootCAs: transport.TLSClientConfig.RootCAs, ServerName: "other.invalid"},
	} {
		transport.TLSClientConfig = config
		_, err = tunneled(t.Context(), transport)

		_, ok := errors.AsType[*tls.CertificateVerificationError](err)
		assert.True(t, ok, "%s: %v", name, err)
		assert.Zero(t, open.Load(), name)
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

				_, err := tunneled(t.Context(), &http.Transport{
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

		_, err := tunneled(t.Context(), &http.Transport{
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

// TestDialerKeepsTheProxy proves that the client asks for the proxy of a request once, and uses the answer. The function
// of the application chooses another proxy each time.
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
				choices := []*url.URL{test.proxy}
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
						choice := choices[len(choices)-1]
						choices = append(choices, &url.URL{Scheme: "http", Host: "other.example.com"})

						return choice, nil
					},
					DialContext: func(_ context.Context, _, address string) (net.Conn, error) {
						assert.Equal(t, test.address, address)

						return conn, nil
					},
				})
				require.Error(t, err)
				assert.Equal(t, test.text, <-sent)
				assert.Len(t, choices, 2)
			})
		})
	}
}

// TestRouteWithoutTunnel proves which requests go to the transport of the application as they are.
func TestRouteWithoutTunnel(t *testing.T) {
	t.Parallel()

	proxied := func(address *url.URL) http.RoundTripper { return &http.Transport{Proxy: http.ProxyURL(address)} }

	for name, test := range map[string]struct {
		transport http.RoundTripper
		address   string
	}{
		"other transport": {failing{}, "http://example.com"},
		"no function":     {&http.Transport{}, "http://example.com"},
		"TLS":             {proxied(&url.URL{Scheme: "http", Host: "proxy.example.com"}), "https://example.com"},
	} {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, test.address, nil)
		transport, same, err := route(test.transport, request)
		require.NoError(t, err, name)
		assert.Equal(t, test.transport, transport, name)
		assert.Same(t, request, same, name)
	}
}
