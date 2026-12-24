// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"cmp"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"unicode"

	"golang.org/x/net/idna"
)

// dialer opens a network connection.
type dialer = func(ctx context.Context, network, address string) (net.Conn, error)

// hostname returns the host of a URL as a name server knows it.
//
// Parameters:
//   - address: the URL.
//
// Returns:
//   - string: the host. A name with other characters than ASCII is converted, unless it is not valid.
func hostname(address *url.URL) string {
	host := address.Hostname()

	if strings.ContainsFunc(host, func(char rune) bool { return char > unicode.MaxASCII }) {
		ascii, err := idna.Lookup.ToASCII(host)
		if err == nil {
			return ascii
		}
	}

	return host
}

// plain returns the function that a transport uses to dial without TLS.
//
// Parameters:
//   - transport: the transport.
//
// Returns:
//   - dialer: the function of the application, or that of package net.
func plain(transport *http.Transport) dialer {
	dial := prefer(transport.DialContext, transport.Dial) //nolint:staticcheck // Applications can still set this field.
	if dial == nil {
		return new(net.Dialer).DialContext
	}

	return dial
}

// prefer returns the function of a transport that dials.
//
// Parameters:
//   - dial: the function that takes a context, or nil.
//   - old: the older one, or nil.
//
// Returns:
//   - dialer: the first one that is not nil, or nil.
func prefer(dial dialer, old func(network, address string) (net.Conn, error)) dialer {
	if dial != nil || old == nil {
		return dial
	}

	return func(_ context.Context, network, address string) (net.Conn, error) { return old(network, address) }
}

// connect connects to the proxy.
//
// Parameters:
//   - ctx: bounds the attempt. The connection outlives it.
//
// Returns:
//   - [net.Conn]: the connection. It uses TLS if the URL of the proxy has the scheme https.
//   - error: an error of the dial function or of TLS, or nil.
func (t *tunnel) connect(ctx context.Context) (net.Conn, error) {
	secure, port := t.proxy.Scheme == "https", "80"
	if secure {
		port = "443"
	}

	host := hostname(t.proxy)
	address := net.JoinHostPort(host, cmp.Or(t.proxy.Port(), port))

	//nolint:staticcheck // Applications can still set the older function.
	if dial := prefer(t.transport.DialTLSContext, t.transport.DialTLS); secure && dial != nil {
		return dial(ctx, "tcp", address)
	}

	conn, err := plain(t.transport)(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}

	if !secure {
		return conn, nil
	}

	return t.handshake(ctx, conn, host)
}

// handshake starts TLS with the proxy.
//
// Parameters:
//   - ctx: bounds the handshake.
//   - conn: the connection to the proxy. It closes when the handshake fails.
//   - host: the name for the certificate, unless the application sets one.
//
// Returns:
//   - [net.Conn]: the connection with TLS.
//   - error: the reason why there is none, or nil.
func (t *tunnel) handshake(ctx context.Context, conn net.Conn, host string) (net.Conn, error) {
	settings := cmp.Or(t.transport.TLSClientConfig, new(tls.Config)).Clone()

	settings.ServerName = cmp.Or(settings.ServerName, host)
	settings.NextProtos = nil

	if limit := t.transport.TLSHandshakeTimeout; limit > 0 {
		var stop context.CancelFunc

		ctx, stop = context.WithTimeout(ctx, limit)
		defer stop()
	}

	secured := tls.Client(conn, settings)

	err := secured.HandshakeContext(ctx)
	if err != nil {
		_ = conn.Close()

		return nil, fmt.Errorf("TLS handshake: %w", err)
	}

	return secured, nil
}
