// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package proxy

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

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

// errStub is the error of a function that the test supplies.
var errStub = errors.New("stub")

// refused is the error for a proxy that refuses with a status code.
type refused int

// Error describes the refusal.
func (r refused) Error() string { return fmt.Sprintf("refused with %d", int(r)) }

// get returns a request for a server.
func get(t *testing.T) *http.Request {
	t.Helper()

	return httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.com", nil)
}

// answering returns a connection to a peer that reads a request, sends an answer and waits for the end.
func answering(t *testing.T, answer string) net.Conn {
	t.Helper()

	near, far := net.Pipe()

	go func() {
		defer func() { _ = far.Close() }()

		reader := bufio.NewReader(far)

		_, err := http.ReadRequest(reader)
		if !assert.NoError(t, err) {
			return
		}

		_, _ = io.WriteString(far, answer)
		_, _ = io.Copy(io.Discard, reader)
	}()

	return near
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
// same server, which expects TLS on port 443. An interim answer comes before the final one.
func relay(t *testing.T, server *httptest.Server) (http.Handler, <-chan *http.Request) {
	t.Helper()

	requests := make(chan *http.Request, 10)
	inside, ok := server.Client().Transport.(*http.Transport)
	require.True(t, ok)

	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request

		dial := inside.DialContext
		if strings.HasSuffix(request.Host, ":443") {
			dial = inside.DialTLSContext
		}

		far, err := dial(request.Context(), "tcp", request.Host)
		if !assert.NoError(t, err) {
			return
		}

		// The client runs TLS with the server, so the proxy needs the connection below it.
		if secure, ok := far.(*tls.Conn); ok {
			far = secure.NetConn()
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

// reach opens a WebSocket connection to a server through a [Transport]. The scheme is ws, or wss for TLS.
func reach(ctx context.Context, scheme string, transport *http.Transport) (net.Conn, error) {
	return reachWith(ctx, scheme, transport, nil)
}

// reachWith is reach with fields for the request.
func reachWith(
	ctx context.Context, scheme string, transport *http.Transport, header http.Header,
) (net.Conn, error) {
	client := &http.Client{Transport: New(transport, func(code int) error { return refused(code) })}

	conn, _, err := websocket.Dial( //nolint:bodyclose // The library closes the body.
		ctx, scheme+"://example.com/mqtt",
		&websocket.DialOptions{HTTPClient: client, HTTPHeader: header, Subprotocols: []string{"mqtt"}},
	)
	if err != nil {
		return nil, err
	}

	stream := websocket.NetConn( //nolint:contextcheck // The connection outlives the call.
		context.Background(), conn, websocket.MessageBinary,
	)

	return stream, nil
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

// serve returns a server that accepts WebSocket connections, and what it gets.
func serve(t *testing.T) (*httptest.Server, <-chan *http.Request, <-chan *websocket.Conn) {
	t.Helper()

	requests := make(chan *http.Request, 1)
	conns := make(chan *websocket.Conn, 1)

	return httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request

		conn, err := websocket.Accept(writer, request, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
		if assert.NoError(t, err) {
			conns <- conn
		}
	})), requests, conns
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

// start makes a call on its own, and returns its result.
func start(call func() error) <-chan error {
	result := make(chan error, 1)

	go func() { result <- call() }()

	return result
}
