// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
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

// role is what a stand-in is for. Each proxy has a stand-in of its own, because a transport also counts the connections
// for each proxy separately.
type role struct {
	// settings is the transport of the application.
	settings *http.Transport
	// proxy is the URL of the proxy, or empty for connections without one.
	proxy string
	// tunnel is whether the module opens a tunnel through the proxy. The URL of that proxy can be empty too.
	tunnel bool
}

// standIn takes the place of a transport of the application.
type standIn struct {
	// transport sends each request on the way in its context.
	transport *http.Transport
	// users is how many requests use it at the moment.
	users int
}

// standIns holds the stand-ins that requests use at the moment.
type standIns struct {
	// used holds the stand-in for each role.
	used map[role]*standIn
	// mu guards the map and what it holds.
	mu sync.Mutex
}

// shared holds the stand-ins of all dial functions. A transport limits the connections to a host only for its own
// requests, so those with the same role have to share one.
//
//nolint:gochecknoglobals // The dial functions of an application can use the same transport and do not know each other.
var shared = standIns{mu: sync.Mutex{}, used: make(map[role]*standIn)}

// Close closes the body and gives back the stand-in.
//
// Returns:
//   - error: the error of the body, or nil.
func (b *body) Close() error {
	defer b.release()

	return b.ReadCloser.Close() //nolint:wrapcheck // The HTTP client describes it.
}

// replace returns a transport that sends each request on the way in its context.
//
// Parameters:
//   - part: what the transport is for. The one of the application stays as it is.
//
// Returns:
//   - [*http.Transport]: the transport, with the other settings of the application.
func replace(part role) *http.Transport {
	transport := part.settings.Clone()

	// Connections are for one request only, so that of a redirect must not stay open.
	transport.DisableKeepAlives = true
	// The request for WebSocket exists only in HTTP/1.1.
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)

	transport.Proxy = func(request *http.Request) (*url.URL, error) { return chosen(request.Context()).proxy, nil }
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		return chosen(ctx).dial(network, address)
	}

	if part.tunnel {
		// The transport would call these functions with the address of the server, past the tunnel.
		transport.DialTLSContext = nil
		transport.DialTLS = nil //nolint:staticcheck // Applications can still set this field.
	}

	return transport
}

// release gives back a stand-in.
//
// Parameters:
//   - part: its role.
func (s *standIns) release(part role) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// The transport waits for the answer of a SOCKS proxy, even after the end of the request. This ends the wait.
	s.used[part].transport.CloseIdleConnections()

	s.used[part].users--

	if s.used[part].users == 0 {
		delete(s.used, part)
	}
}

// take returns the stand-in for a role. The caller has to release it.
//
// Parameters:
//   - part: the role.
//
// Returns:
//   - [*http.Transport]: the stand-in. Other requests can use it too.
func (s *standIns) take(part role) *http.Transport {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.used[part] == nil {
		s.used[part] = &standIn{transport: replace(part), users: 0}
	}

	s.used[part].users++

	return s.used[part].transport
}
