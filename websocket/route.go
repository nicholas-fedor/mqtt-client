// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sync"
)

// choice is the way of a request to its server.
type choice struct {
	// proxy is the SOCKS proxy that the transport uses, or nil.
	proxy *url.URL
	// dial connects to the server, directly or through a tunnel, or to the SOCKS proxy. It ends with the request.
	dial func(network, address string) (net.Conn, error)
}

// choiceKey is the key of the choice in the context of a request.
type choiceKey struct{}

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

// bind keeps the Proxy-Authorization field of an attempt with the receiver of its first request. A redirect can lead to
// a request with another proxy or without one, and the field is not for that.
//
// Parameters:
//   - request: the request. It stays as it is.
//   - part: the role of the stand-in for the request.
//
// Returns:
//   - [*http.Request]: a copy of the request. It has no such field when somebody else gets it.
func (u *upgrade) bind(request *http.Request, part role) *http.Request {
	bound := request.Clone(request.Context())

	if !part.tunnel {
		// The server gets the fields, also through a SOCKS proxy.
		part.proxy = ""
	}

	if u.receiver.settings == nil {
		u.receiver = part
	}

	if u.receiver != part {
		takeCredentials(bound.Header)
	}

	return bound
}

// send carries out a request.
//
// A request for an HTTP proxy goes through a tunnel of the module. The HTTP client opens one only for a request with
// TLS. Its error for a refusal has no status code, and it takes an interim answer for a refusal. It hands any other
// request to the proxy itself, which often drops the fields for WebSocket.
//
// Parameters:
//   - request: the request. The end of its context also ends the dial. The transport of the application gets it as it
//     is when the proxy is not known, because there is no Proxy function or no [*http.Transport].
//
// Returns:
//   - [*http.Response]: the answer of the server. The caller has to close its body.
//   - error: the reason why there is no answer, or nil.
func (u *upgrade) send(request *http.Request) (*http.Response, error) {
	settings, ok := u.transport.(*http.Transport)
	if !ok || settings.Proxy == nil {
		return u.transport.RoundTrip(request) //nolint:wrapcheck // The HTTP client describes it.
	}

	// The function can choose another proxy each time, so nothing else calls it for this request.
	proxy, err := settings.Proxy(request)
	if err != nil {
		return nil, fmt.Errorf("choosing the proxy: %w", err)
	}

	ctx, dial, part := request.Context(), plain(settings), role{settings: settings, proxy: "", tunnel: false}

	if proxy != nil {
		part.proxy = proxy.String()
		part.tunnel = proxy.Scheme != "socks5" && proxy.Scheme != "socks5h"
	}

	request = u.bind(request, part)

	if part.tunnel {
		opener := &tunnel{transport: settings, proxy: proxy, credentials: takeCredentials(request.Header)}

		proxy, dial = nil, opener.open
	}

	way := choice{proxy: proxy, dial: func(network, address string) (net.Conn, error) {
		// The context of the transport goes on after the request.
		return dial(ctx, network, address)
	}}

	replacement := shared.take(part)
	release := sync.OnceFunc(func() { shared.release(part) })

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
