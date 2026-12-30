// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// permanentError is an error of a dial function that says that another attempt is of no use.
type permanentError struct{}

// Error describes the error.
func (permanentError) Error() string { return "permanent" }

// Permanent reports that the error is permanent.
func (permanentError) Permanent() bool { return true }

// lost returns the reason for the end of a connection that a packet of the broker ended.
func lost(kind packet.Type, code packet.ReasonCode) error {
	return &link.LostError{Err: &refusal{kind: kind, code: code}}
}

// TestBackoff proves that the wait doubles up to a minute, and that up to half of it is left to chance.
func TestBackoff(t *testing.T) {
	t.Parallel()

	for failures, longest := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 6: 32 * time.Second, 7: time.Minute, 8: time.Minute, math.MaxInt32: time.Minute,
	} {
		seen := map[time.Duration]bool{}

		for range 100 {
			wait, again := Backoff(failures, errStub)
			assert.True(t, again)
			assert.LessOrEqual(t, wait, longest)
			assert.Greater(t, wait, longest/2)

			seen[wait] = true
		}

		assert.Greater(t, len(seen), 1)
	}
}

// TestIsTemporary proves which errors can go away on their own.
func TestIsTemporary(t *testing.T) {
	t.Parallel()

	for code, temporary := range map[packet.ReasonCode]bool{
		packet.ServerUnavailable: true, packet.ServerBusy: true, packet.QuotaExceeded: true,
		packet.ConnectionRateExceeded: true, packet.NotAuthorized: false, packet.Banned: false,
		packet.UseAnotherServer: false,
	} {
		assert.Equal(t, temporary, IsTemporary(&refusal{kind: packet.TypeConnAck, code: code}, inspect), "%+v", code)
	}

	assert.True(t, IsTemporary(fmt.Errorf("attempt: %w", &link.NetworkError{Err: errStub}), inspect))
	assert.False(t, IsTemporary(&link.NetworkError{Err: permanentError{}}, inspect))
	assert.False(t, IsTemporary(errStub, inspect))
	assert.False(t, IsTemporary(nil, inspect))
}

// TestIsTemporaryAfterALoss proves that a lost connection can come back whatever the broker said, unless another client
// has taken over.
func TestIsTemporaryAfterALoss(t *testing.T) {
	t.Parallel()

	refused := lost(packet.TypeDisconnect, packet.NotAuthorized)

	for name, test := range map[string]struct {
		failure error
		want    bool
	}{
		"no reason":                        {link.ErrConnectionLost, true},
		"not authorized":                   {refused, true},
		"taken over":                       {lost(packet.TypeDisconnect, packet.SessionTakenOver), false},
		"failed attempt of another client": {&link.LostError{Err: &attemptError{err: refused}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, IsTemporary(test.failure, inspect))
		})
	}
}

// TestIsTemporaryAfterALossElsewhere proves that the error of an attempt keeps its say when it wraps the lost connection
// of another client.
func TestIsTemporaryAfterALossElsewhere(t *testing.T) {
	t.Parallel()

	refused := lost(packet.TypeDisconnect, packet.NotAuthorized)

	for name, test := range map[string]struct {
		failure error
		want    bool
	}{
		"dial error":           {&link.NetworkError{Err: link.ErrConnectionLost}, true},
		"permanent dial error": {&link.NetworkError{Err: fmt.Errorf("%w: %w", permanentError{}, refused)}, false},
		"refused dial":         {&link.NetworkError{Err: refused}, false},
		"credentials":          {refused, false},
		"attempt inside":       {&link.LostError{Err: &attemptError{err: refused}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, IsTemporary(&attemptError{err: test.failure}, inspect))
		})
	}
}

// TestIsTakeover proves that only a DISCONNECT packet tells of another client.
func TestIsTakeover(t *testing.T) {
	t.Parallel()

	assert.True(t, isTakeover(lost(packet.TypeDisconnect, packet.SessionTakenOver), inspect))
	assert.False(t, isTakeover(lost(packet.TypeConnAck, packet.SessionTakenOver), inspect))
	assert.False(t, isTakeover(lost(packet.TypeDisconnect, packet.ServerBusy), inspect))
	assert.False(t, isTakeover(errStub, inspect))
}
