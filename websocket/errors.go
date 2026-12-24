// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"errors"
	"net/http"
	"strconv"
)

// StatusError reports a server that answers the request for a WebSocket connection with something else. That can
// be a redirect without a valid URL.
//
// It also reports a proxy that refuses a tunnel of the module. A browser hides the answer, so a program never gets this
// error there.
type StatusError struct {
	// Code is the HTTP status code.
	Code int
	// proxy is whether the answer is that of a proxy.
	proxy bool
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
)

// Error describes the answer.
//
// Returns:
//   - string: who refused, the status code and its meaning.
func (s *StatusError) Error() string {
	text := "server refused the WebSocket connection: "
	if s.proxy {
		text = "proxy refused the tunnel: "
	}

	text += strconv.Itoa(s.Code)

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
