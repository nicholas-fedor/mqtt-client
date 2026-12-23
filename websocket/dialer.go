// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/coder/websocket"
)

// Options holds the settings of the connections. The zero value works.
type Options struct {
	// Header holds fields for the HTTP request, such as a token. A Host field takes the place of the host in the URL.
	Header http.Header
	// HTTPClient makes the request. Its transport holds the settings for TLS and proxies. The default is
	// [http.DefaultClient], which uses the proxy of the environment.
	HTTPClient *http.Client
}

// upgrade makes the HTTP requests of one attempt to connect.
type upgrade struct {
	// transport carries out the requests.
	transport http.RoundTripper
	// network is the network connection of the server that agreed to WebSocket, or nil.
	network io.Closer
}

const (
	// subprotocol is the name of MQTT among the protocols that run over WebSocket.
	subprotocol = "mqtt"
	// maxRequests is how many requests an attempt makes at most when servers redirect it.
	maxRequests = 10
)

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
	invalid := cmp.Or(checkURL(address), checkHeader(options.Header))
	header := options.Header.Clone()

	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		if invalid != nil {
			return nil, &permanentError{err: invalid}
		}

		upgrade := &upgrade{transport: nil, network: nil}

		//nolint:bodyclose,exhaustruct_v5 // The library closes the body, and MQTT does not need its other options.
		opened, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{
			HTTPClient: upgrade.client(options.HTTPClient), HTTPHeader: header, Host: header.Get("Host"),
			Subprotocols: []string{subprotocol},
		})
		if err != nil {
			return nil, describe(response, err)
		}

		if opened.Subprotocol() == "" {
			_ = opened.CloseNow() //nolint:errcheck // Nobody uses the connection.

			return nil, &permanentError{err: ErrSubprotocol}
		}

		stream := websocket.NetConn( //nolint:contextcheck // The connection outlives the call and keeps nothing of it.
			context.Background(), opened, websocket.MessageBinary,
		)

		return &conn{Conn: stream, network: upgrade.network, closed: atomic.Bool{}}, nil
	}
}

// checkHeader checks the fields for the HTTP request, which the HTTP client would refuse at each attempt.
//
// Parameters:
//   - header: the fields.
//
// Returns:
//   - error: an error that names a field that HTTP cannot carry, or nil. It does not hold the value, which can be a
//     token.
func checkHeader(header http.Header) error {
	separates := func(char rune) bool {
		return char <= ' ' || char > '~' || strings.ContainsRune(`"(),/:;<=>?@[\]{}`, char)
	}
	controls := func(char rune) bool { return char < ' ' && char != '\t' || char == '\x7F' }

	for name, values := range header {
		if name == "" || strings.ContainsFunc(name, separates) {
			return fmt.Errorf("%w: name %q", errHeader, name)
		}

		for _, value := range values {
			if strings.ContainsFunc(value, controls) {
				return fmt.Errorf("%w: control character in the value of %s", errHeader, name)
			}
		}
	}

	return nil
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

// describe describes the error of an attempt to connect.
//
// Parameters:
//   - response: the answer of the server, or nil.
//   - failure: the error.
//
// Returns:
//   - error: the description. It does not hold the URL, which can have a token.
func describe(response *http.Response, failure error) error {
	agreed := response != nil && response.StatusCode == http.StatusSwitchingProtocols

	if request, ok := errors.AsType[*url.Error](failure); ok {
		failure = fmt.Errorf("HTTP request: %w", request.Err)
	}

	switch {
	case errors.Is(failure, websocket.ErrBadStatus):
		return &StatusError{Code: response.StatusCode}
	case agreed && !strings.EqualFold(response.Header.Get("Sec-WebSocket-Protocol"), subprotocol):
		return &permanentError{err: fmt.Errorf("%w: %w", ErrSubprotocol, failure)}
	case agreed || errors.Is(failure, http.ErrSchemeMismatch):
		// The server breaks the rules of WebSocket, or it does not speak TLS.
		return &permanentError{err: failure}
	default:
		return failure
	}
}

// RoundTrip carries out a request, and notes the network connection when the server agrees to WebSocket.
//
// Parameters:
//   - request: the request.
//
// Returns:
//   - [*http.Response]: the answer of the server.
//   - error: the reason why there is no answer, or nil.
func (u *upgrade) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := u.transport.RoundTrip(request)
	if err != nil {
		return nil, err //nolint:wrapcheck // The HTTP client describes it.
	}

	if response.StatusCode == http.StatusSwitchingProtocols {
		u.network = response.Body
	}

	return response, nil
}

// client returns the HTTP client for the attempt.
//
// Parameters:
//   - base: the client of the application, or nil for [http.DefaultClient]. It stays as it is.
//
// Returns:
//   - [*http.Client]: the client. It does not follow a redirect that gives up TLS.
func (u *upgrade) client(base *http.Client) *http.Client {
	client := *cmp.Or(base, http.DefaultClient)
	follow := client.CheckRedirect

	u.transport = cmp.Or(client.Transport, http.DefaultTransport)
	client.Transport = u
	client.CheckRedirect = func(request *http.Request, via []*http.Request) error {
		switch {
		case via[len(via)-1].URL.Scheme == "https" && request.URL.Scheme != "https":
			return &permanentError{err: errInsecure}
		case follow != nil:
			return follow(request, via)
		case len(via) >= maxRequests:
			return &permanentError{err: errRedirects}
		default:
			return nil
		}
	}

	return &client
}
