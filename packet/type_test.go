// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestTypeNames checks the names of the packet types.
func TestTypeNames(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "CONNECT", TypeConnect.String())
	assert.Equal(t, "AUTH", TypeAuth.String())
	assert.Equal(t, "packet type 0", Type(0).String())
	assert.Equal(t, "packet type 16", Type(16).String())
}

// TestTypeSet checks the members of a set.
func TestTypeSet(t *testing.T) {
	t.Parallel()

	assert.True(t, inPubAcks.has(TypePubAck))
	assert.False(t, inPubAcks.has(TypePubRel))
	assert.True(t, inMessages.has(willProperties))
}
