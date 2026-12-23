// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestEncoderKeepsTheFirstError proves that a later error does not replace the first.
func TestEncoderKeepsTheFirstError(t *testing.T) {
	t.Parallel()

	var out encoder

	out.fail(nil)
	require.NoError(t, out.err)

	out.packetID(0)
	out.binary("data", make([]byte, math.MaxUint16+1))
	require.EqualError(t, out.err, "protocol error: packet identifier is 0")
}

// TestPrefix proves that a prefix goes in front of the bytes that it counts.
func TestPrefix(t *testing.T) {
	t.Parallel()

	out := encoder{data: []byte("before-after")}
	out.prefix(7, 200, 'x')
	require.NoError(t, out.err)
	assert.Equal(t, []byte("before-x\xC8\x01after"), out.data)

	out.prefix(0, maxVarint+1)
	require.ErrorIs(t, out.err, ErrTooLarge)
}
