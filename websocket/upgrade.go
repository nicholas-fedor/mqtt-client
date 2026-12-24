// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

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

// upgrade makes the HTTP requests of one attempt to connect.
type upgrade struct {
	// transport carries out the requests.
	transport http.RoundTripper
	// network is the network connection of the server that agreed to WebSocket, or nil.
	network io.Closer
	// receiver is who gets a Proxy-Authorization field: the proxy of the first request, or the server when that has no
	// tunnel. It is empty before the first request.
	receiver role
}

// maxRequests is how many requests an attempt makes at most when servers redirect it.
const maxRequests = 10

// The errors of the HTTP request.
var (
	// errHeader reports a field that an HTTP request cannot carry.
	errHeader = errors.New("invalid HTTP header field")
	// errInsecure reports a redirect that would send the password of the client without TLS.
	errInsecure = errors.New("server redirects from TLS to a URL without it")
	// errRedirects reports redirects that do not seem to end.
	errRedirects = errors.New("server redirects too many times")
)

// checkOptions checks the fields for the HTTP request, which the HTTP client would refuse at each attempt.
//
// Parameters:
//   - options: the settings.
//
// Returns:
//   - error: an error that names a field that HTTP cannot carry, or nil. It does not hold the value, which can be a
//     token.
func checkOptions(options Options) error {
	separates := func(char rune) bool {
		return char <= ' ' || char > '~' || strings.ContainsRune(`"(),/:;<=>?@[\]{}`, char)
	}
	controls := func(char rune) bool { return char < ' ' && char != '\t' || char == '\x7F' }

	for name, values := range options.Header {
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
		return &StatusError{Code: response.StatusCode, proxy: false}
	case agreed && !strings.EqualFold(response.Header.Get("Sec-WebSocket-Protocol"), subprotocol):
		return &permanentError{err: fmt.Errorf("%w: %w", ErrSubprotocol, failure)}
	case agreed || errors.Is(failure, http.ErrSchemeMismatch):
		// The server breaks the rules of WebSocket, or it does not speak TLS.
		return &permanentError{err: failure}
	default:
		return failure
	}
}

// open connects to a broker.
//
// Parameters:
//   - ctx: bounds the attempt. The connection outlives it.
//   - address: the URL of the broker.
//   - options: the settings.
//
// Returns:
//   - [net.Conn]: the connection.
//   - error: the reason why there is none, or nil. It does not hold the URL, which can have a token.
func open(ctx context.Context, address string, options Options) (net.Conn, error) {
	upgrade := &upgrade{transport: nil, network: nil, receiver: role{settings: nil, proxy: "", tunnel: false}}

	//nolint:bodyclose,exhaustruct_v5 // The library closes the body, and MQTT does not need its other options.
	opened, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{
		HTTPClient: upgrade.client(options.HTTPClient), HTTPHeader: options.Header, Host: options.Header.Get("Host"),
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

// refusal makes the refusal of a redirect permanent, because the next attempt gets the same redirect.
//
// Parameters:
//   - failure: what the CheckRedirect function of the application returned.
//
// Returns:
//   - error: the permanent error. It is the failure itself when that is no refusal, or when it has a method Permanent
//     that decides.
func refusal(failure error) error {
	_, decides := errors.AsType[interface {
		error
		Permanent() bool
	}](failure)
	_, network := errors.AsType[net.Error](failure)

	switch {
	case failure == nil, decides:
		return failure
	case failure == http.ErrUseLastResponse: //nolint:err113,errorlint // The HTTP client compares it in the same way.
		// The redirect becomes the answer of the server.
		return failure
	case network, errors.Is(failure, context.Canceled):
		// The function could not decide, such as when it ran out of time.
		return failure
	default:
		return &permanentError{err: failure}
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
	response, err := u.send(request)
	if err != nil {
		return nil, err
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
			return refusal(follow(request, via))
		case len(via) >= maxRequests:
			return &permanentError{err: errRedirects}
		default:
			return nil
		}
	}

	return &client
}
