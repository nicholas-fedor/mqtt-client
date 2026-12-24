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
	"net/url"
	"sync"
)

// body is the body of an answer that does not agree to WebSocket. Its connection counts for the limit of the transport
// until it closes.
type body struct {
	io.ReadCloser

	// release gives back the stand-in. Only the first call has an effect.
	release func()
}

// choice is the way of a request to its server.
type choice struct {
	// proxy is the SOCKS proxy that the transport uses, or nil.
	proxy *url.URL
	// dial connects to the server, directly or through a tunnel, or to the SOCKS proxy. It ends with the request.
	dial func(network, address string) (net.Conn, error)
}

// choiceKey is the key of the choice in the context of a request.
type choiceKey struct{}

// standIn takes the place of a transport of the application.
type standIn struct {
	// transport sends each request on the way in its context.
	transport *http.Transport
	// users is how many requests use it at the moment.
	users int
}

// standIns holds the stand-ins that requests use at the moment, by the transport of the application.
type standIns struct {
	// used holds the stand-ins.
	used map[*http.Transport]*standIn
	// mu guards the map and what it holds.
	mu sync.Mutex
}

// shared holds the stand-ins of all dial functions. A transport limits the connections to a host only for its own
// requests, so those with the same settings have to share one.
//
//nolint:gochecknoglobals // The dial functions of an application can use the same transport and do not know each other.
var shared = standIns{mu: sync.Mutex{}, used: make(map[*http.Transport]*standIn)}

// Close closes the body and gives back the stand-in.
//
// Returns:
//   - error: the error of the body, or nil.
func (b *body) Close() error {
	defer b.release()

	return b.ReadCloser.Close() //nolint:wrapcheck // The HTTP client describes it.
}

// chosen returns the choice in a context.
//
// Parameters:
//   - ctx: the context of a request or of its connection.
//
// Returns:
//   - choice: the choice.
func chosen(ctx context.Context) choice {
	way, _ := ctx.Value(choiceKey{}).(choice) //nolint:errcheck,revive // Every request to a stand-in has one.

	return way
}

// replace returns a transport that sends each request on the way in its context.
//
// Parameters:
//   - settings: the transport of the application. It stays as it is.
//
// Returns:
//   - [*http.Transport]: the transport, with the other settings of the application.
func replace(settings *http.Transport) *http.Transport {
	transport := settings.Clone()

	// Connections are for one request only, so that of a redirect must not stay open.
	transport.DisableKeepAlives = true
	// The request for WebSocket exists only in HTTP/1.1.
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)

	transport.Proxy = func(request *http.Request) (*url.URL, error) { return chosen(request.Context()).proxy, nil }
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		return chosen(ctx).dial(network, address)
	}

	return transport
}

// send carries out a request.
//
// The HTTP client would hand a request without TLS to an HTTP proxy, which often drops the fields for WebSocket. Such a
// request goes through a tunnel instead.
//
// Parameters:
//   - transport: the transport of the application. It gets the request as it is when that uses TLS, and when the proxy
//     is not known because there is no Proxy function or no [*http.Transport].
//   - request: the request. The end of its context also ends the dial.
//
// Returns:
//   - [*http.Response]: the answer of the server. The caller has to close its body.
//   - error: the reason why there is no answer, or nil.
func send(transport http.RoundTripper, request *http.Request) (*http.Response, error) {
	settings, ok := transport.(*http.Transport)
	if !ok || settings.Proxy == nil || request.URL.Scheme != "http" {
		return transport.RoundTrip(request) //nolint:wrapcheck // The HTTP client describes it.
	}

	// The function can choose another proxy each time, so nothing else calls it for this request.
	proxy, err := settings.Proxy(request)
	if err != nil {
		return nil, fmt.Errorf("choosing the proxy: %w", err)
	}

	ctx, dial := request.Context(), plain(settings)

	if proxy != nil && proxy.Scheme != "socks5" && proxy.Scheme != "socks5h" {
		request = request.Clone(ctx)

		opener := &tunnel{transport: settings, proxy: proxy, credentials: takeCredentials(request.Header)}

		proxy, dial = nil, opener.open
	}

	way := choice{proxy: proxy, dial: func(network, address string) (net.Conn, error) {
		// The context of the transport goes on after the request.
		return dial(ctx, network, address)
	}}

	replacement := shared.take(settings)
	release := sync.OnceFunc(func() { shared.release(settings) })

	response, err := replacement.RoundTrip(request.WithContext(context.WithValue(ctx, choiceKey{}, way)))
	if err != nil {
		release()

		return nil, err //nolint:wrapcheck // The HTTP client describes it.
	}

	if response.StatusCode == http.StatusSwitchingProtocols {
		// The transport does not count a connection that it hands over.
		release()

		return response, nil
	}

	response.Body = &body{ReadCloser: response.Body, release: release}

	return response, nil
}

// release gives back a stand-in.
//
// Parameters:
//   - settings: the transport of the application.
func (s *standIns) release(settings *http.Transport) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// The transport waits for the answer of a SOCKS proxy, even after the end of the request. This ends the wait.
	s.used[settings].transport.CloseIdleConnections()

	s.used[settings].users--

	if s.used[settings].users == 0 {
		delete(s.used, settings)
	}
}

// take returns the stand-in for a transport. The caller has to release it.
//
// Parameters:
//   - settings: the transport of the application.
//
// Returns:
//   - [*http.Transport]: the stand-in. Other requests can use it too.
func (s *standIns) take(settings *http.Transport) *http.Transport {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.used[settings] == nil {
		s.used[settings] = &standIn{transport: replace(settings), users: 0}
	}

	s.used[settings].users++

	return s.used[settings].transport
}
