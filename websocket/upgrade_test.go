// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"testing/synctest"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failing is an HTTP transport whose requests fail.
type failing struct{}

// RoundTrip fails.
func (failing) RoundTrip(*http.Request) (*http.Response, error) { return nil, errStub }

// serve returns a server that accepts WebSocket connections with a subprotocol, and what it gets. An empty
// subprotocol stands for none.
func serve(t *testing.T, subprotocol string) (*httptest.Server, <-chan *http.Request, <-chan *websocket.Conn) {
	t.Helper()

	requests := make(chan *http.Request, 1)
	conns := make(chan *websocket.Conn, 1)

	return httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request

		conn, err := websocket.Accept(writer, request, &websocket.AcceptOptions{Subprotocols: []string{subprotocol}})
		if assert.NoError(t, err) {
			conns <- conn
		}
	})), requests, conns
}

// dial connects to a server.
func dial(ctx context.Context, server *httptest.Server) (net.Conn, error) {
	return Dialer("ws://example.com", Options{HTTPClient: server.Client()})(ctx, "", "")
}

// reach connects to a server. The scheme is ws, or wss for TLS.
func reach(ctx context.Context, scheme string, transport *http.Transport) (net.Conn, error) {
	return Dialer(scheme+"://example.com/mqtt", Options{HTTPClient: &http.Client{Transport: transport}})(ctx, "", "")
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

// refuse returns a CheckRedirect function that returns an error, or nil to accept every redirect.
func refuse(err error) func(*http.Request, []*http.Request) error {
	return func(*http.Request, []*http.Request) error { return err }
}

// connected returns the two ends of a connection. They close after the test.
func connected(t *testing.T) (*websocket.Conn, net.Conn) {
	t.Helper()

	server, _, conns := serve(t, "mqtt")
	conn, err := dial(t.Context(), server)
	require.NoError(t, err)

	broker := <-conns

	t.Cleanup(func() {
		_ = broker.CloseNow()
		_ = conn.Close()
	})

	return broker, conn
}

// TestDialer proves that the client asks for MQTT [MQTT-6.0.0-3], with the fields that the application adds.
func TestDialer(t *testing.T) {
	t.Parallel()

	for _, scheme := range []string{"ws", "wss"} {
		t.Run(scheme, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, requests, conns := serve(t, "mqtt")
				header := http.Header{"Authorization": {"Bearer token"}}
				dial := Dialer(scheme+"://example.com/path?key=value", Options{Header: header, HTTPClient: server.Client()})

				header.Set("Authorization", "changed later")

				conn, err := dial(t.Context(), "tcp", "ignored:1883")
				require.NoError(t, err)

				request := <-requests
				assert.Equal(t, "example.com", request.Host)
				assert.Equal(t, "/path?key=value", request.URL.String())
				assert.Equal(t, scheme == "wss", request.TLS != nil)
				assert.Equal(t, "mqtt", request.Header.Get("Sec-WebSocket-Protocol"))
				assert.Equal(t, "Bearer token", request.Header.Get("Authorization"))

				require.NoError(t, (<-conns).CloseNow())
				_ = conn.Close()
			})
		})
	}
}

// TestDialerOutlivesTheContext proves that the end of the context of the attempt does not end the connection.
func TestDialerOutlivesTheContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t, "mqtt")
		ctx, cancel := context.WithCancel(t.Context())
		conn, err := dial(ctx, server)
		require.NoError(t, err)

		broker := <-conns

		cancel()
		synctest.Wait()

		result := start(func() error { return broker.Write(t.Context(), websocket.MessageBinary, []byte("x")) })

		_, err = conn.Read(make([]byte, 1))
		require.NoError(t, err)
		require.NoError(t, <-result)
		require.NoError(t, broker.CloseNow())
		_ = conn.Close()
	})
}

// TestDialerGivesUp proves that an attempt ends with its context.
func TestDialerGivesUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			<-request.Context().Done()
		}))
		ctx, cancel := context.WithCancelCause(t.Context())
		result := start(func() error {
			_, err := dial(ctx, server)

			return err
		})

		synctest.Wait()
		cancel(errStub)

		err := <-result
		require.Error(t, err)
		assert.False(t, isPermanent(err))
	})
}

// TestDialerWithoutMQTT proves that the client does not use a server that speaks WebSocket and not MQTT.
func TestDialerWithoutMQTT(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t, "")
		_, err := dial(t.Context(), server)
		require.ErrorIs(t, err, ErrSubprotocol)
		assert.True(t, isPermanent(err))

		_, _, err = (<-conns).Read(t.Context())
		require.Error(t, err)
	})
}

// TestDialerRefusesTheHeader proves that a field that HTTP cannot carry is a permanent error, which does not show the
// value.
func TestDialerRefusesTheHeader(t *testing.T) {
	t.Parallel()

	client := &http.Client{Transport: failing{}}

	for name, value := range map[string]string{
		"Authorization": "Bearer hidden\n", "Host": "hidden\x7F", "": "hidden", "Two Words": "hidden", "Colon:": "hidden",
	} {
		_, err := Dialer("ws://b", Options{Header: http.Header{name: {value}}, HTTPClient: client})(t.Context(), "", "")
		require.ErrorIs(t, err, errHeader, name)
		assert.True(t, isPermanent(err), name)
		assert.NotContains(t, err.Error(), "hidden")
	}

	header := http.Header{"X-Name_1.~!": {"tab\tand ö", ""}}
	_, err := Dialer("ws://b", Options{Header: header, HTTPClient: client})(t.Context(), "", "")
	require.ErrorIs(t, err, errStub)
}

// TestDialerHost proves that a Host field takes the place of the host in the URL.
func TestDialerHost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, requests, conns := serve(t, "mqtt")
		options := Options{Header: http.Header{"Host": {"broker.example.com"}}, HTTPClient: server.Client()}
		conn, err := Dialer("ws://example.com", options)(t.Context(), "", "")
		require.NoError(t, err)
		assert.Equal(t, "broker.example.com", (<-requests).Host)
		require.NoError(t, (<-conns).CloseNow())
		_ = conn.Close()
	})
}

// TestDialerRedirect proves that the client follows a redirect, but not to a URL without TLS and not for ever.
//
// A refusal is permanent, also that of the application. It is not when the error of the application says so, or when
// the application could not decide.
func TestDialerRedirect(t *testing.T) {
	t.Parallel()

	last := fmt.Errorf("own error: %w", http.ErrUseLastResponse)
	busy := fmt.Errorf("own error: %w", &StatusError{Code: http.StatusServiceUnavailable})
	canceled := fmt.Errorf("own error: %w", context.Canceled)
	late := fmt.Errorf("own error: %w", os.ErrDeadlineExceeded)
	lookup := &net.DNSError{Err: "server misbehaving", Name: "policy.example.com", IsTemporary: true}

	for name, test := range map[string]struct {
		// target is where the server redirects the first request to.
		target string
		// check is the CheckRedirect function of the application, or nil.
		check func(request *http.Request, via []*http.Request) error
		// want is the error, or nil.
		want error
		// requests is how many requests the server gets.
		requests int
		// permanent is whether the client gives up.
		permanent bool
	}{
		"same scheme":      {"wss://example.com/end", nil, nil, 2, false},
		"without TLS":      {"ws://example.com/end", nil, errInsecure, 1, true},
		"HTTP":             {"http://example.com/end", nil, errInsecure, 1, true},
		"loop":             {"/", nil, errRedirects, 10, true},
		"own check":        {"/end", refuse(errStub), errStub, 1, true},
		"own lax check":    {"http://example.com/end", refuse(nil), errInsecure, 1, true},
		"passes own check": {"/end", refuse(nil), nil, 2, false},
		// The HTTP client takes only the error itself for a request to use the last response.
		"own check with a wrapped error": {"/end", refuse(last), last, 1, true},
		"own check that can pass":        {"/end", refuse(busy), busy, 1, false},
		"own check canceled":             {"/end", refuse(canceled), canceled, 1, false},
		"own check out of time":          {"/end", refuse(late), late, 1, false},
		"own check without network":      {"/end", refuse(lookup), lookup, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				requests := 0
				server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					requests++

					if request.URL.Path != "/end" {
						http.Redirect(writer, request, test.target, http.StatusFound)

						return
					}

					conn, err := websocket.Accept(writer, request, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
					if assert.NoError(t, err) {
						_ = conn.CloseNow()
					}
				}))
				client := server.Client()
				client.CheckRedirect = test.check

				conn, err := Dialer("wss://example.com/", Options{HTTPClient: client})(t.Context(), "", "")
				if err == nil {
					_ = conn.Close()
				}

				synctest.Wait()
				require.ErrorIs(t, err, test.want)
				assert.Equal(t, test.requests, requests)
				assert.Equal(t, test.permanent, isPermanent(err))
			})
		})
	}
}

// TestDialerRedirectAsAnswer proves that a redirect is the answer of the server when the application asks for that.
func TestDialerRedirectAsAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := httptest.NewTestServer(t, http.RedirectHandler("/end", http.StatusFound))
		server.Client().CheckRedirect = refuse(http.ErrUseLastResponse)

		_, err := dial(t.Context(), server)
		assert.Equal(t, &StatusError{Code: http.StatusFound}, err)
		assert.True(t, isPermanent(err))
	})
}

// TestDialerRedirectReferer proves that the target of a redirect does not get the URL that led there, which can have a
// token. A Referer field of the application stays as it is.
func TestDialerRedirectReferer(t *testing.T) {
	t.Parallel()

	const own = "https://own.example.com"

	// The field comes from the header, in either spelling and also empty, or from the check of the application. The
	// target gets that value, or no field when the application sets none.
	for name, test := range map[string]struct {
		// header holds the fields of the application.
		header http.Header
		// check is the CheckRedirect function of the application, or nil.
		check func(request *http.Request, via []*http.Request) error
		// want holds the values that the target gets.
		want []string
	}{
		"no field":                   {nil, nil, nil},
		"own field":                  {http.Header{"Referer": {own}}, nil, []string{own}},
		"own field in small letters": {http.Header{"referer": {own}}, nil, []string{own}},
		"own empty field":            {http.Header{"Referer": {""}}, nil, []string{""}},
		"own check": {nil, func(request *http.Request, _ []*http.Request) error {
			// A field that the function gets would stay as another value.
			request.Header.Add("Referer", own)

			return nil
		}, []string{own}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				fields := make(chan []string, 1)
				handler := func(writer http.ResponseWriter, request *http.Request) {
					if request.Host == "example.com" {
						http.Redirect(writer, request, "ws://other.example.com", http.StatusFound)

						return
					}

					fields <- request.Header["Referer"]

					http.NotFound(writer, request)
				}
				client := httptest.NewTestServer(t, http.HandlerFunc(handler)).Client()
				client.CheckRedirect = test.check

				options := Options{Header: test.header, HTTPClient: client}
				_, err := Dialer("ws://example.com/?token=hidden", options)(t.Context(), "", "")
				require.ErrorContains(t, err, "404")
				assert.Equal(t, test.want, <-fields)
			})
		})
	}
}

// TestDialerRedirectRefererPerTarget proves that the application can change its Referer field for the target of one
// redirect. The next target gets the field without that change.
func TestDialerRedirectRefererPerTarget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var fields []string

		server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			fields = append(fields, request.Header.Get("Referer"))

			switch request.URL.Path {
			case "/":
				http.Redirect(writer, request, "/middle", http.StatusFound)
			case "/middle":
				http.Redirect(writer, request, "/end", http.StatusFound)
			default:
				http.NotFound(writer, request)
			}
		}))
		client := server.Client()
		client.CheckRedirect = func(request *http.Request, _ []*http.Request) error {
			if request.URL.Path == "/middle" {
				request.Header["Referer"][0] = "changed"
			}

			return nil
		}

		options := Options{Header: http.Header{"Referer": {"own"}}, HTTPClient: client}
		_, err := Dialer("ws://example.com/", options)(t.Context(), "", "")
		require.ErrorContains(t, err, "404")
		assert.Equal(t, []string{"own", "changed", "own"}, fields)
	})
}

// TestDialerTunnelRefused proves that the answer of a proxy decides whether another attempt follows, with TLS or
// without, and that the error tells the proxy from the server.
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

				for _, scheme := range []string{"ws", "wss"} {
					_, err := reach(t.Context(), scheme, transport)
					require.EqualError(t, err, "HTTP request: proxy refused the tunnel: "+test.text)
					assert.Equal(t, test.permanent, isPermanent(err))

					answer, ok := errors.AsType[*StatusError](err)
					require.True(t, ok)
					assert.Equal(t, code, answer.Code)
				}
			})
		})
	}
}
