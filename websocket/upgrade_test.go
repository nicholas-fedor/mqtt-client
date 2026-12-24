// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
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

// TestDialerBreaksOff proves that the client gives up on a server that agrees to a WebSocket connection and then does
// not keep to the agreement.
func TestDialerBreaksOff(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// subprotocol is what the server selects.
		subprotocol string
		// other reports whether the server does not speak MQTT.
		other bool
	}{
		"another subprotocol": {"chat", true},
		"wrong handshake":     {"mqtt", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
					writer.Header().Set("Connection", "Upgrade")
					writer.Header().Set("Upgrade", "websocket")
					writer.Header().Set("Sec-WebSocket-Protocol", test.subprotocol)
					writer.WriteHeader(http.StatusSwitchingProtocols)
				}))

				_, err := dial(t.Context(), server)
				require.Error(t, err)
				assert.Equal(t, test.other, errors.Is(err, ErrSubprotocol), "error: %v", err)
				assert.True(t, isPermanent(err))
			})
		})
	}
}

// TestDialerRefused proves that the caller learns the status code of a refusal, and that the client gives up only when
// another attempt cannot help.
func TestDialerRefused(t *testing.T) {
	t.Parallel()

	for code, permanent := range map[int]bool{http.StatusNotFound: true, http.StatusServiceUnavailable: false} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
					writer.WriteHeader(code)
				}))

				_, err := dial(t.Context(), server)
				refusal, ok := errors.AsType[*StatusError](err)
				require.True(t, ok, "error: %v", err)
				assert.Equal(t, code, refusal.Code)
				assert.Equal(t, permanent, isPermanent(err))
			})
		})
	}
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

// TestDialerHidesTheURL proves that the error of a request that fails does not show a token in the URL.
func TestDialerHidesTheURL(t *testing.T) {
	t.Parallel()

	client := &http.Client{Transport: failing{}}
	_, err := Dialer("ws://user:hidden@example.com/?token=hidden", Options{HTTPClient: client})(t.Context(), "", "")
	require.ErrorIs(t, err, errStub)
	assert.False(t, isPermanent(err))
	assert.NotContains(t, err.Error(), "hidden")
}

// TestDialerWithoutTLS proves that a server that does not speak TLS ends the attempts for a wss URL, and that the
// client does not use a certificate of an unknown authority.
func TestDialerWithoutTLS(t *testing.T) {
	t.Parallel()

	plain := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(plain.Close)

	_, err := Dialer("wss://"+plain.Listener.Addr().String(), Options{})(t.Context(), "", "")
	require.ErrorIs(t, err, http.ErrSchemeMismatch)
	assert.True(t, isPermanent(err))

	secure := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(secure.Close)

	_, err = Dialer("wss://"+secure.Listener.Addr().String(), Options{})(t.Context(), "", "")

	_, ok := errors.AsType[*tls.CertificateVerificationError](err)
	assert.True(t, ok, "error: %v", err)
}
