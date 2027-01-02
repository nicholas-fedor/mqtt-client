// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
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

// permanentError is an error of a dial function that says whether another attempt is of no use.
type permanentError bool

// Error describes the error.
func (permanentError) Error() string { return "permanent" }

// Permanent reports whether the error is permanent.
func (p permanentError) Permanent() bool { return bool(p) }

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
	assert.False(t, IsTemporary(&link.NetworkError{Err: permanentError(true)}, inspect))
	assert.False(t, IsTemporary(errStub, inspect))
	assert.False(t, IsTemporary(nil, inspect))
}

// TestIsTemporaryAfterARefusedDial proves that a dial error with a method Permanent decides itself, also when it holds a
// refusal by another broker. The reason code counts for one without the method.
func TestIsTemporaryAfterARefusedDial(t *testing.T) {
	t.Parallel()

	busy := &refusal{kind: packet.TypeConnAck, code: packet.ServerBusy}
	refused := &refusal{kind: packet.TypeConnAck, code: packet.NotAuthorized}

	for name, test := range map[string]struct {
		dial error
		want bool
	}{
		"busy":                    {busy, true},
		"busy and permanent":      {fmt.Errorf("%w: %w", permanentError(true), busy), false},
		"refused":                 {refused, false},
		"refused and can go away": {fmt.Errorf("%w: %w", permanentError(false), refused), true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, IsTemporary(&link.NetworkError{Err: test.dial}, inspect))
		})
	}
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
		"permanent dial error": {&link.NetworkError{Err: fmt.Errorf("%w: %w", permanentError(true), refused)}, false},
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

// TestIsTakeover proves that only a DISCONNECT packet on the client's own connection tells of a takeover.
func TestIsTakeover(t *testing.T) {
	t.Parallel()

	taken := lost(packet.TypeDisconnect, packet.SessionTakenOver)

	for name, test := range map[string]struct {
		reason error
		want   bool
	}{
		"taken over": {fmt.Errorf("stopped: %w", taken), true},
		"taken over, as an application says it": {
			fmt.Errorf("%w: %w", link.ErrConnectionLost, &refusal{packet.TypeDisconnect, packet.SessionTakenOver}), true,
		},
		"another packet":                   {lost(packet.TypeConnAck, packet.SessionTakenOver), false},
		"another code":                     {lost(packet.TypeDisconnect, packet.ServerBusy), false},
		"no loss":                          {errStub, false},
		"loss of another client":           {&link.LostError{Err: fmt.Errorf("read: %w", taken)}, false},
		"failed attempt of another client": {&link.LostError{Err: &attemptError{err: taken}}, false},
		"attempt":                          {&attemptError{err: taken}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, isTakeover(test.reason, inspect))
		})
	}
}
