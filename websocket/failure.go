// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/coder/websocket"
)

// The errors that take the place of those that quote an answer.
var (
	// errAnswer reports an answer that the client cannot read. It is not permanent, because an answer looks the same
	// when the connection breaks in the middle of a line.
	errAnswer = errors.New("the answer is cut off, too long or not HTTP")
	// errHandshake reports a server that agrees to WebSocket and does not do its part. The client cannot tell that from
	// a transport of the application that does not hand over the connection.
	errHandshake = errors.New(
		"server breaks the rules of the WebSocket handshake, or the HTTP transport wraps the connection",
	)
)

// conceal replaces an error that can quote an answer, because a server can copy the URL into its answer.
//
// Parameters:
//   - ctx: the context of the request.
//   - failure: the error of reading the answer.
//
// Returns:
//   - error: errAnswer. It is the failure itself when that comes from the network or the context, or when it has a
//     method Permanent, which only errors of the application have.
func conceal(ctx context.Context, failure error) error {
	_, network := errors.AsType[net.Error](failure)
	cut := errors.Is(failure, io.ErrUnexpectedEOF)

	if network || cut || decides(failure) || errors.Is(failure, context.Cause(ctx)) {
		return failure
	}

	return errAnswer
}

// decides reports whether an error says itself if another attempt can help.
//
// Parameters:
//   - failure: the error, or nil.
//
// Returns:
//   - bool: whether it has a method Permanent.
func decides(failure error) bool {
	_, ok := errors.AsType[interface {
		error
		Permanent() bool
	}](failure)

	return ok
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
	case failure == nil, decides(failure):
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
