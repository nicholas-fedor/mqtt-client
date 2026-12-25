// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"cmp"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
)

// Options holds the settings of the connections.
//
// The zero value works. In a browser it is the only one that does.
type Options struct {
	// Header holds fields for the HTTP request, such as a token. A Host field takes the place of the host in the URL.
	// It can have a port, but no scheme and no path.
	//
	// A Proxy-Authorization field has one receiver. That is the proxy of the first request when the module opens a
	// tunnel through it, and the server otherwise. After a redirect, a request to another receiver goes without it.
	Header http.Header
	// HTTPClient makes the request. Its transport holds the settings for TLS and proxies. The default is
	// [http.DefaultClient], which uses the proxy of the environment.
	//
	// The module opens the tunnel through an HTTP proxy when the transport is an [*http.Transport]. Any other one uses
	// the proxy in its own way. Many proxies then do not pass on the request for a ws URL, and a proxy that refuses the
	// request for a wss URL causes no [*StatusError].
	//
	// A server can copy a token from the URL into its answer, so the errors of the module do not quote an answer. An
	// error from the code of the application stays as it is and can quote one. Such code can be a transport other than
	// an [*http.Transport], a function such as OnProxyConnectResponse or a hook of a trace. When a connection from a
	// dial function fails in the middle of an answer, its error stays only if it is a [net.Error] or has a method
	// Permanent() bool.
	//
	// When the transport has a Proxy function, its MaxConnsPerHost limit counts the requests of the module apart from
	// all others, even without a proxy. An application that needs one limit for both has to keep it itself.
	//
	// When its CheckRedirect function refuses a redirect, the error is permanent. A [net.Error] or the error of a
	// context that has ended is no refusal. An error with a method Permanent() bool decides itself.
	HTTPClient *http.Client
}

// subprotocol is the name of MQTT among the protocols that run over WebSocket.
const subprotocol = "mqtt"

// messageSize is how many bytes a message to the broker holds at most.
const messageSize = 16 << 10

// Dialer returns a dial function that connects to a broker over WebSocket.
//
// Parameters:
//   - address: the URL of the broker. Its scheme is ws, or wss for TLS.
//   - options: the settings.
//
// Returns:
//   - func: the dial function. It does not use the network and the address that it gets. Its errors can be an
//     [ErrURL], an [ErrSubprotocol], a [*StatusError] or an error of the HTTP client.
func Dialer(address string, options Options) func(ctx context.Context, _, _ string) (net.Conn, error) {
	invalid := cmp.Or(checkURL(address), checkOptions(options))

	options.Header = options.Header.Clone()

	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		if invalid != nil {
			return nil, &permanentError{err: invalid}
		}

		return open(ctx, address, options)
	}
}

// checkURL checks the URL of a broker.
//
// Parameters:
//   - address: the URL.
//
// Returns:
//   - error: an [ErrURL] that says what is wrong, or nil. It does not hold the URL, which can have a password.
func checkURL(address string) error {
	parsed, err := url.Parse(address)
	if err != nil {
		// The error can quote the password, for example when that has a slash.
		return fmt.Errorf("%w: special characters in a user name or a password need escaping", ErrURL)
	}

	if parsed.Scheme != "ws" && parsed.Scheme != "wss" {
		return fmt.Errorf("%w: scheme %q is not ws or wss", ErrURL, parsed.Scheme)
	}

	if parsed.Host == "" {
		return fmt.Errorf("%w: no host", ErrURL)
	}

	return nil
}
