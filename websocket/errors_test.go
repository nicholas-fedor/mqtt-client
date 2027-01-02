// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errStub is an error for the tests.
var errStub = errors.New("stub")

// start makes a call on its own, and returns its result.
func start(call func() error) <-chan error {
	result := make(chan error, 1)

	go func() { result <- call() }()

	return result
}

// isPermanent reports whether the client gives up after an error.
func isPermanent(failure error) bool {
	permanent, ok := errors.AsType[interface {
		error
		Permanent() bool
	}](failure)

	return ok && permanent.Permanent()
}

// TestStatusError proves the text of a refusal by a server or a proxy, and for which ones another attempt is of no use.
func TestStatusError(t *testing.T) {
	t.Parallel()

	for code, want := range map[int]struct {
		text      string
		permanent bool
	}{
		200: {"200 OK", true},
		401: {"401 Unauthorized", true},
		404: {"404 Not Found", true},
		408: {"408 Request Timeout", false},
		425: {"425 Too Early", false},
		429: {"429 Too Many Requests", false},
		500: {"500 Internal Server Error", false},
		503: {"503 Service Unavailable", false},
		599: {"599", false},
	} {
		refusal := &StatusError{Code: code}
		require.EqualError(t, refusal, "server refused the WebSocket connection: "+want.text)
		assert.Equal(t, want.permanent, refusal.Permanent(), want.text)
		require.EqualError(t, &StatusError{Code: code, proxy: true}, "proxy refused the tunnel: "+want.text)
	}
}

// TestCloseError proves the text of an end by the server, and that the error of the library stays.
func TestCloseError(t *testing.T) {
	t.Parallel()

	// The cases hold the error of the library, and the text. A browser has no such error.
	for name, test := range map[string]struct {
		err  error
		text string
	}{
		"in a browser":     {nil, `server closed the connection with status 1008 and reason "no\n\"entry\""`},
		"with the library": {errStub, "stub"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			failure := &CloseError{Code: 1008, Reason: "no\n\"entry\"", err: test.err}
			require.EqualError(t, failure, test.text)
			require.ErrorIs(t, failure.Unwrap(), test.err)
		})
	}
}

// TestPermanentError proves that a permanent error tells what is wrong.
func TestPermanentError(t *testing.T) {
	t.Parallel()

	failure := &permanentError{err: errStub}
	require.EqualError(t, failure, "stub")
	require.ErrorIs(t, failure, errStub)
	assert.True(t, failure.Permanent())
}
