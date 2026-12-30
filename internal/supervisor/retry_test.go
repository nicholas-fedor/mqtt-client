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

// TestOpenerIsPassing proves which errors can go away on their own.
func TestOpenerIsPassing(t *testing.T) {
	t.Parallel()

	opener := NewOpener(Config{Inspect: inspect}, "")

	for code, passing := range map[packet.ReasonCode]bool{
		packet.ServerUnavailable: true, packet.ServerBusy: true, packet.QuotaExceeded: true,
		packet.ConnectionRateExceeded: true, packet.NotAuthorized: false, packet.Banned: false,
		packet.UseAnotherServer: false,
	} {
		assert.Equal(t, passing, opener.isPassing(&refusal{kind: packet.TypeConnAck, code: code}), "%+v", code)
	}

	assert.True(t, opener.isPassing(fmt.Errorf("attempt: %w", &link.NetworkError{Err: errStub})))
	assert.False(t, opener.isPassing(&link.NetworkError{Err: permanentError{}}))
	assert.False(t, opener.isPassing(errStub))
}

// TestOpenerIsTakeover proves that only a DISCONNECT packet tells of another client.
func TestOpenerIsTakeover(t *testing.T) {
	t.Parallel()

	opener := NewOpener(Config{Inspect: inspect}, "")

	lost := func(kind packet.Type, code packet.ReasonCode) error {
		return fmt.Errorf("lost: %w", &refusal{kind: kind, code: code})
	}

	assert.True(t, opener.isTakeover(lost(packet.TypeDisconnect, packet.SessionTakenOver)))
	assert.False(t, opener.isTakeover(lost(packet.TypeConnAck, packet.SessionTakenOver)))
	assert.False(t, opener.isTakeover(lost(packet.TypeDisconnect, packet.ServerBusy)))
	assert.False(t, opener.isTakeover(errStub))
}
