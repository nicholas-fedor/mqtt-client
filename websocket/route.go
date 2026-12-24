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

// send carries out a request.
//
// A request for an HTTP proxy goes through a tunnel of the module. The HTTP client opens one only for a request with
// TLS. Its error for a refusal has no status code, and it takes an interim answer for a refusal. It hands any other
// request to the proxy itself, which often drops the fields for WebSocket.
//
// Parameters:
//   - transport: the transport of the application. It gets the request as it is when the proxy is not known, because
//     there is no Proxy function or no [*http.Transport].
//   - request: the request. The end of its context also ends the dial.
//
// Returns:
//   - [*http.Response]: the answer of the server. The caller has to close its body.
//   - error: the reason why there is no answer, or nil.
func send(transport http.RoundTripper, request *http.Request) (*http.Response, error) {
	settings, ok := transport.(*http.Transport)
	if !ok || settings.Proxy == nil {
		return transport.RoundTrip(request) //nolint:wrapcheck // The HTTP client describes it.
	}

	// The function can choose another proxy each time, so nothing else calls it for this request.
	proxy, err := settings.Proxy(request)
	if err != nil {
		return nil, fmt.Errorf("choosing the proxy: %w", err)
	}

	ctx, dial, part := request.Context(), plain(settings), role{settings: settings, proxy: "", tunnel: false}

	if proxy != nil {
		part.proxy = proxy.String()
	}

	if proxy != nil && proxy.Scheme != "socks5" && proxy.Scheme != "socks5h" {
		request = request.Clone(ctx)

		opener := &tunnel{transport: settings, proxy: proxy, credentials: takeCredentials(request.Header)}

		proxy, dial, part.tunnel = nil, opener.open, true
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
