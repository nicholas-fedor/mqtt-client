// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSpare proves that a large packet does not hold its memory while the connection is idle.
func TestSpare(t *testing.T) {
	t.Parallel()

	assert.Nil(t, spare(make([]byte, spareSize+1)))

	kept := spare(make([]byte, spareSize))
	assert.Empty(t, kept)
	assert.Equal(t, spareSize, cap(kept))
}
