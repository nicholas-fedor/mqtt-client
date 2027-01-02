// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/coder/websocket"

	"github.com/nicholas-fedor/mqtt-client/websocket/internal/proxy"
)

// errHandshake reports a server that agrees to WebSocket and does not do its part. The client cannot tell that from a
// transport of the application that does not hand over the connection.
var errHandshake = errors.New(
	"server breaks the rules of the WebSocket handshake, or the HTTP transport wraps the connection",
)

// explain gives the error of a read the status code and the reason of the server as data.
//
// Parameters:
//   - failure: the error of the library.
//
// Returns:
//   - error: a [*CloseError] with the text of the failure. It is the failure itself when the server has reported no
//     error.
func explain(failure error) error {
	received, ok := errors.AsType[websocket.CloseError](failure)
	if !ok || isOrderly(int(received.Code)) {
		return failure
	}

	return &CloseError{Code: int(received.Code), Reason: received.Reason, err: failure}
}

// describe describes the error of an attempt to connect.
//
// Parameters:
//   - response: the answer of the server, or nil.
//   - failure: the error.
//
// Returns:
//   - error: the description. It does not hold the URL, which can have a token, or the fields of an answer that agrees
//     to WebSocket.
func describe(response *http.Response, failure error) error {
	agreed := response != nil && response.StatusCode == http.StatusSwitchingProtocols

	if request, ok := errors.AsType[*url.Error](failure); ok {
		failure = fmt.Errorf("HTTP request: %w", request.Err)
	}

	switch {
	case errors.Is(failure, websocket.ErrBadStatus):
		return &StatusError{Code: response.StatusCode, proxy: false}
	case agreed && !strings.EqualFold(response.Header.Get("Sec-WebSocket-Protocol"), subprotocol):
		return &permanentError{err: ErrSubprotocol}
	case agreed:
		return &permanentError{err: errHandshake}
	case errors.Is(failure, http.ErrSchemeMismatch):
		// The server does not speak TLS.
		return &permanentError{err: failure}
	default:
		return failure
	}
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
	_, network := errors.AsType[net.Error](failure)

	switch {
	case failure == nil, proxy.Decides(failure):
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
