// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sync"
)

// Transport carries out the requests of one attempt to connect. Only one goroutine at a time can use it.
type Transport struct {
	// base is the transport of the application.
	base http.RoundTripper
	// refusal returns the error for a proxy that refuses a tunnel with a status code.
	refusal func(code int) error
	// receiver is who gets a Proxy-Authorization field: the proxy of the first request, or the server when that has no
	// tunnel. It is empty before the first request.
	receiver role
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

// New returns the transport for one attempt.
//
// Parameters:
//   - base: the transport of the application. It stays as it is.
//   - refusal: returns the error for a proxy that refuses a tunnel with a status code.
//
// Returns:
//   - *Transport: the transport.
func New(base http.RoundTripper, refusal func(code int) error) *Transport {
	return &Transport{base: base, refusal: refusal, receiver: role{settings: nil, proxy: "", tunnel: false}}
}

// RoundTrip carries out a request. It goes through a tunnel when the application chooses an HTTP proxy.
//
// The transport of the application itself carries it out when the proxy is not known. That is the case without a Proxy
// function, or when the transport is not an [*http.Transport].
//
// Parameters:
//   - request: the request. It stays as it is. The end of its context also ends the dial.
//
// Returns:
//   - [*http.Response]: the answer of the server. The caller has to close its body.
//   - error: the reason why there is no answer, or nil. Only an error from the code of the
//     application can quote an answer.
func (t *Transport) RoundTrip(request *http.Request) (*http.Response, error) {
	part, proxy, err := t.choose(request)
	if err != nil {
		return nil, err
	}

	request = t.bind(request, part)

	settings := part.settings

	if settings == nil {
		return t.base.RoundTrip(request) //nolint:wrapcheck // The HTTP client describes it.
	}

	if settings.Proxy == nil {
		return exchange(settings, request)
	}

	ctx, dial := request.Context(), plain(settings)

	if part.tunnel {
		// The HTTP client would hand a request without TLS to the proxy itself, which often drops the fields for
		// WebSocket. It would also take an interim answer for a refusal.
		credentials := request.Header.Get("Proxy-Authorization")
		request.Header.Del("Proxy-Authorization")

		opener := &tunnel{transport: settings, proxy: proxy, credentials: credentials, refusal: t.refusal}

		proxy, dial = nil, opener.open
	}

	way := choice{proxy: proxy, dial: func(network, address string) (net.Conn, error) {
		// The context of the transport goes on after the request.
		return dial(ctx, network, address)
	}}

	replacement := shared.take(part)
	release := sync.OnceFunc(func() { shared.release(part) })

	response, err := exchange(replacement, request.WithContext(context.WithValue(ctx, choiceKey{}, way)))
	if err != nil {
		release()

		return nil, err
	}

	if response.StatusCode == http.StatusSwitchingProtocols {
		// The transport does not count a connection that it hands over.
		release()

		return response, nil
	}

	response.Body = &body{ReadCloser: response.Body, release: release}

	return response, nil
}

// bind returns the request that goes out. It keeps the Proxy-Authorization field of an attempt with the receiver of its
// first request. A redirect can lead to a request with another proxy or without one, and the field is not for that.
//
// Parameters:
//   - request: the request, after the choice of its proxy. It stays as it is.
//   - part: the role of the stand-in for the request.
//
// Returns:
//   - [*http.Request]: a copy of the request. The fields that the HTTP client or the module handles itself have their
//     usual spelling. It has no Proxy-Authorization field when somebody else gets it.
func (t *Transport) bind(request *http.Request, part role) *http.Request {
	bound := request.WithContext(request.Context())
	// Only the copy changes, so the functions of the application that choose a proxy or check a redirect find its own
	// spelling. They can also add fields in any spelling.
	bound.Header = Respell(request.Header)

	if !part.tunnel {
		// The server gets the fields, also through a SOCKS proxy.
		part.proxy = ""
	}

	if t.receiver.settings == nil {
		t.receiver = part
	}

	if t.receiver != part {
		bound.Header.Del("Proxy-Authorization")
	}

	return bound
}

// choose asks the function of the application for the proxy of a request.
//
// Parameters:
//   - request: the request. The function can change its fields.
//
// Returns:
//   - role: the role of the stand-in for the request. It has no settings without an [*http.Transport].
//   - [*url.URL]: the proxy, or nil when there is none or the module cannot know it.
//   - error: the error of the function, or nil.
func (t *Transport) choose(request *http.Request) (role, *url.URL, error) {
	settings, ok := t.base.(*http.Transport)
	part := role{settings: settings, proxy: "", tunnel: false}

	var proxy *url.URL

	if ok && settings.Proxy != nil {
		var err error

		// The function can choose another proxy each time, so nothing else calls it for this request.
		proxy, err = settings.Proxy(request)
		if err != nil {
			return part, nil, fmt.Errorf("choosing the proxy: %w", err)
		}
	}

	if proxy != nil {
		part.proxy = proxy.String()
		part.tunnel = proxy.Scheme != "socks5" && proxy.Scheme != "socks5h"
	}

	return part, proxy, nil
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
