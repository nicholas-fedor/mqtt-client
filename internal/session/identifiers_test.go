// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestIdentifiers proves that each packet identifier is unused and not 0 [MQTT-2.2.1-3].
func TestIdentifiers(t *testing.T) {
	t.Parallel()

	identifiers := &identifiers{last: math.MaxUint16 - 1}

	identifiers.reserve(1)
	assert.Equal(t, uint16(math.MaxUint16), identifiers.take())
	assert.Equal(t, uint16(2), identifiers.take())

	identifiers.release(1)

	taken := map[uint16]bool{math.MaxUint16: true, 2: true}

	for identifiers.free() {
		id := identifiers.take()
		assert.NotZero(t, id)
		assert.False(t, taken[id], "%d is in use", id)

		taken[id] = true
	}

	assert.Len(t, taken, math.MaxUint16)

	identifiers.release(700)
	assert.True(t, identifiers.free())
	assert.Equal(t, uint16(700), identifiers.take())
}
