// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"errors"
	"net/http"
	"strconv"
)

// StatusError reports a server that answers the request for a WebSocket connection with something else.
type StatusError struct {
	// Code is the HTTP status code.
	Code int
}

// permanentError is an error that another attempt does not repair.
type permanentError struct {
	// err is the error.
	err error
}

// The errors of a connection that cannot carry MQTT.
var (
	// ErrURL reports a URL that cannot be the address of a broker.
	ErrURL = errors.New("invalid WebSocket URL")
	// ErrSubprotocol reports a server that speaks WebSocket and did not agree to MQTT.
	ErrSubprotocol = errors.New("server did not select the mqtt subprotocol")
	// errHeader reports a field that an HTTP request cannot carry.
	errHeader = errors.New("invalid HTTP header field")
	// errInsecure reports a redirect that would send the password of the client without TLS.
	errInsecure = errors.New("server redirects from TLS to a URL without it")
	// errRedirects reports redirects that do not seem to end.
	errRedirects = errors.New("server redirects too many times")
)

// Error describes the answer.
//
// Returns:
//   - string: the status code and its meaning.
func (s *StatusError) Error() string {
	text := "server refused the WebSocket connection: " + strconv.Itoa(s.Code)

	if meaning := http.StatusText(s.Code); meaning != "" {
		text += " " + meaning
	}

	return text
}

// Permanent reports whether the server will give the same answer to another attempt.
//
// Returns:
//   - bool: false for a failure of the server and when it asks to come back later.
func (s *StatusError) Permanent() bool {
	switch s.Code {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return false
	default:
		return s.Code < http.StatusInternalServerError
	}
}

// Error describes the error.
//
// Returns:
//   - string: the text of the error that it holds.
func (p *permanentError) Error() string {
	return p.err.Error()
}

// Permanent reports that another attempt is of no use.
//
// Returns:
//   - bool: true.
func (p *permanentError) Permanent() bool {
	return true
}

// Unwrap returns the error that it holds.
//
// Returns:
//   - error: the error.
func (p *permanentError) Unwrap() error {
	return p.err
}
