// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// askNobody makes an HTTP request that gets no connection.
func askNobody(t *testing.T, ctx context.Context) {
	t.Helper()

	transport := &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) { return nil, errStub },
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodGet, "http://example.com", nil)
	_, err := transport.RoundTrip(request) //nolint:bodyclose // There is no answer.
	require.ErrorIs(t, err, errStub)
}

// TestDialerHidesAnEarlyAnswer proves that no error quotes a server that answers before it has the whole request.
func TestDialerHidesAnEarlyAnswer(t *testing.T) {
	t.Parallel()

	// Each function is what the dial function does before it connects.
	for name, prepare := range map[string]func(t *testing.T, ctx context.Context){
		"no own request":             func(*testing.T, context.Context) {},
		"own request, no connection": askNobody,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				conn, far := net.Pipe()
				defer func() { _ = far.Close() }()

				// The server answers after one byte. The rest of the request then waits, with most of the long field.
				go func() {
					_, _ = io.ReadFull(far, make([]byte, 1))
					_, _ = io.WriteString(far, "/?token=hidden\r\n")
				}()

				transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					prepare(t, ctx)

					return conn, nil
				}}
				_, err := Dialer("ws://example.com", Options{
					Header:     http.Header{"Cookie": {strings.Repeat("a", 1<<13)}},
					HTTPClient: &http.Client{Transport: transport},
				})(t.Context(), "", "")
				require.ErrorIs(t, err, errAnswer)
				assert.NotContains(t, err.Error(), "hidden")
			})
		})
	}
}

// TestDialerInterimAnswer proves that the error of the application stays as it is when it refuses an interim answer.
// After one that it accepts, the error still does not quote the next answer.
func TestDialerInterimAnswer(t *testing.T) {
	t.Parallel()

	// The key is what the hook of the application returns, and the value the error of the attempt.
	for refusal, want := range map[error]error{errStub: errStub, nil: errAnswer} {
		t.Run(want.Error(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := httptest.NewTestServer(t, say(t, "HTTP/1.1 103 Early Hints\r\n\r\n/?token=hidden\r\n"))
				transport := settings(t, server, "")
				transport.Proxy = nil

				ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
					Got1xxResponse: func(int, textproto.MIMEHeader) error { return refusal },
				})

				_, err := reach(ctx, "ws", transport)
				require.ErrorIs(t, err, want)
			})
		})
	}
}

// TestDialerHidesTheAnswerToARetry proves that no error quotes the answer to a request that the transport resends.
func TestDialerHidesTheAnswerToARetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The connection of the first attempt stays idle. The server closes it when the request of the second one arrives.
		handlers := make(chan http.HandlerFunc, 3)
		handlers <- func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusNotFound) }
		handlers <- say(t, "")
		handlers <- say(t, "/?token=hidden\r\n")

		transport := settings(t, httptest.NewTestServer(t, http.HandlerFunc(
			func(writer http.ResponseWriter, request *http.Request) { (<-handlers)(writer, request) },
		)), "")
		transport.Proxy = nil

		_, err := reach(t.Context(), "ws", transport)
		require.ErrorContains(t, err, "404")

		_, err = reach(t.Context(), "ws", transport)
		require.ErrorIs(t, err, errAnswer)
		assert.Empty(t, handlers)
	})
}

// TestDialerRetryFails proves that the error of a dial stays as it is when the transport dials because an idle
// connection got a wrong answer.
func TestDialerRetryFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, far := net.Pipe()
		defer func() { _ = far.Close() }()

		conns := make(chan net.Conn, 1)
		conns <- conn

		transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
			select {
			case conn := <-conns:
				return conn, nil
			default:
				return nil, errStub
			}
		}}

		go func() {
			_, _ = http.ReadRequest(bufio.NewReader(far))
			_, _ = io.WriteString(far, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
		}()

		_, err := reach(t.Context(), "ws", transport)
		require.ErrorContains(t, err, "404")

		// The server reads nothing of the second request, so the transport sends that again.
		result := start(func() error {
			_, failure := reach(t.Context(), "ws", transport)

			return failure
		})

		synctest.Wait()

		_, err = io.WriteString(far, "no HTTP\r\n")
		require.NoError(t, err)
		require.ErrorIs(t, <-result, errStub)
	})
}

// TestDialerOwnRequest proves that the errors of the functions for proxies and connections stay as they are when the
// function has made an HTTP request of its own.
func TestDialerOwnRequest(t *testing.T) {
	t.Parallel()

	// Each case has a transport with a function that makes a request and fails.
	for name, test := range map[string]struct {
		// scheme is that of the URL.
		scheme string
		// transport returns the transport.
		transport func(ask func(ctx context.Context)) *http.Transport
	}{
		"dial": {"ws", func(ask func(context.Context)) *http.Transport {
			return &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				ask(ctx)

				return nil, errStub
			}}
		}},
		"dial with TLS": {"wss", func(ask func(context.Context)) *http.Transport {
			return &http.Transport{
				Proxy: http.ProxyURL(nil),
				DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					ask(ctx)

					return nil, errStub
				},
			}
		}},
		"proxy": {"ws", func(ask func(context.Context)) *http.Transport {
			return &http.Transport{Proxy: func(request *http.Request) (*url.URL, error) {
				ask(request.Context())

				return nil, errStub
			}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := httptest.NewTestServer(t, http.NotFoundHandler())

				_, err := reach(t.Context(), test.scheme, test.transport(func(ctx context.Context) {
					request := httptest.NewRequestWithContext(ctx, http.MethodGet, "http://example.com", nil)
					response, err := server.Client().Transport.RoundTrip(request)
					require.NoError(t, err)
					require.NoError(t, response.Body.Close())
				}))
				require.ErrorIs(t, err, errStub)
			})
		})
	}
}
