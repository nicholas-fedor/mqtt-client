// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStatusError proves the text of a refusal, and for which ones another attempt is of no use.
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
