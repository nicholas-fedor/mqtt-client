// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wrapping is an HTTP transport that wraps the body of an answer, so that nobody can write to it.
type wrapping struct{ http.RoundTripper }

// RoundTrip carries out a request.
func (w wrapping) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := w.RoundTripper.RoundTrip(request)
	if err != nil {
		return nil, err
	}

	response.Body = struct{ io.ReadCloser }{response.Body}

	return response, nil
}

// ending is a network connection of an application. Its error after it is closed is permanent.
type ending struct{ net.Conn }

// Read reads from the connection.
func (e ending) Read(buffer []byte) (int, error) {
	count, err := e.Conn.Read(buffer)
	if errors.Is(err, io.ErrClosedPipe) {
		err = &permanentError{err: err}
	}

	return count, err
}

// say returns a handler that sends a text as it is and closes the connection.
func say(t *testing.T, text string) http.HandlerFunc {
	t.Helper()

	return func(writer http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(writer).Hijack()
		if !assert.NoError(t, err) {
			return
		}

		_, _ = io.WriteString(conn, text)
		_ = conn.Close()
	}
}

// TestDialerBreaksOff proves that the client gives up on a server that agrees to a WebSocket connection and then does
// not keep to the agreement. The error does not quote the fields of the server.
func TestDialerBreaksOff(t *testing.T) {
	t.Parallel()

	// The key is the subprotocol that the server selects.
	for subprotocol, want := range map[string]error{"chat": ErrSubprotocol, "mqtt": errHandshake} {
		t.Run(subprotocol, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
					writer.Header().Set("Connection", "/?token=hidden")
					writer.Header().Set("Sec-WebSocket-Protocol", subprotocol)
					writer.WriteHeader(http.StatusSwitchingProtocols)
				}))

				_, err := dial(t.Context(), server)
				assert.Equal(t, &permanentError{err: want}, err)
			})
		})
	}
}

// TestDialerWrappedConnection proves that the client gives up when the transport of the application does not hand over
// the connection. The server does nothing wrong.
func TestDialerWrappedConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t, "mqtt")
		client := server.Client()
		client.Transport = wrapping{client.Transport}

		_, err := Dialer("ws://example.com", Options{HTTPClient: client})(t.Context(), "", "")
		assert.Equal(t, &permanentError{err: errHandshake}, err)
		require.NoError(t, (<-conns).CloseNow())
	})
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

// TestDialerHidesTheURL proves that the error of a request that fails does not show a token in the URL.
func TestDialerHidesTheURL(t *testing.T) {
	t.Parallel()

	client := &http.Client{Transport: failing{}}
	_, err := Dialer("ws://user:hidden@example.com/?token=hidden", Options{HTTPClient: client})(t.Context(), "", "")
	require.ErrorIs(t, err, errStub)
	assert.False(t, isPermanent(err))
	assert.NotContains(t, err.Error(), "hidden")
}

// TestDialerHidesTheAnswer proves that no error quotes an answer. The server has copied the token of the URL into that.
// Only an answer that the client can read ends the attempts.
func TestDialerHidesTheAnswer(t *testing.T) {
	t.Parallel()

	const unreadable = "HTTP request: the answer is cut off, too long or not HTTP"

	// The server sends each answer and closes the connection.
	for name, test := range map[string]struct {
		// answer is what the server sends.
		answer string
		// text is the error.
		text string
		// permanent is whether the client gives up.
		permanent bool
	}{
		"redirect to an invalid URL": {
			"HTTP/1.1 302 Found\r\nLocation: http://h/%zz?token=hidden\r\nContent-Length: 0\r\n\r\n",
			"server refused the WebSocket connection: 302 Found", true,
		},
		"redirect with a control character": {
			"HTTP/1.1 302 Found\r\nLocation: http://h\x7F/?token=hidden\r\n\r\n", unreadable, false,
		},
		"invalid length": {"HTTP/1.1 404 Not Found\r\nContent-Length: /?token=hidden\r\n\r\n", unreadable, false},
		"echo":           {"GET /?token=hidden HTTP/1.1\r\n\r\n", unreadable, false},
		"cut off": {
			"HTTP/1.1 302 Found\r\n", "HTTP request: net/http: HTTP/1.x transport connection broken: unexpected EOF", false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				transport := settings(t, httptest.NewTestServer(t, say(t, test.answer)), "")

				// The module sends the request on another way when the transport has a function for proxies.
				for _, proxy := range []func(*http.Request) (*url.URL, error){nil, http.ProxyURL(nil)} {
					transport.Proxy = proxy

					_, err := reach(t.Context(), "ws", transport)
					require.EqualError(t, err, test.text)
					assert.Equal(t, test.permanent, isPermanent(err))
				}
			})
		})
	}
}

// TestDialerKeepsTheReason proves that an attempt that ends in the middle of an answer still returns the reason.
func TestDialerKeepsTheReason(t *testing.T) {
	t.Parallel()

	// Each case ends the attempt after the first line of the answer.
	for name, test := range map[string]struct {
		// end ends the attempt.
		end func(cancel context.CancelCauseFunc, conn net.Conn)
		// want is the error.
		want error
	}{
		"context": {func(cancel context.CancelCauseFunc, _ net.Conn) { cancel(errStub) }, errStub},
		"network": {
			func(_ context.CancelCauseFunc, conn net.Conn) { _ = conn.SetReadDeadline(time.Now()) },
			os.ErrDeadlineExceeded,
		},
		"connection of the application": {
			func(_ context.CancelCauseFunc, conn net.Conn) { _ = conn.Close() }, io.ErrClosedPipe,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)

				conn, far := net.Pipe()
				result := start(func() error {
					_, err := reach(ctx, "ws", &http.Transport{
						DialContext: func(context.Context, string, string) (net.Conn, error) {
							return ending{conn}, nil
						},
					})

					return err
				})

				_, err := http.ReadRequest(bufio.NewReader(far))
				require.NoError(t, err)

				_, err = io.WriteString(far, "HTTP/1.1 302 Found\r\n")
				require.NoError(t, err)
				synctest.Wait()
				test.end(cancel, conn)
				require.ErrorIs(t, <-result, test.want)
			})
		})
	}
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
