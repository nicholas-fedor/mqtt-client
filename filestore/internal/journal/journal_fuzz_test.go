// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package journal

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzRead proves that no journal fails in another way than with an error, and that what it holds can be written again.
func FuzzRead(f *testing.F) {
	journal, _, sizes := journalOf(changes())
	f.Add(journal)
	f.Add(journal[:sizes[2]+5])
	f.Add([]byte(magic))

	f.Fuzz(func(t *testing.T, data []byte) {
		state, err := Read(data)
		if err != nil {
			require.ErrorIs(t, err, ErrCorrupt)

			return
		}

		assert.LessOrEqual(t, state.Size, len(data))

		again, _ := New(state.Records)
		repeated, err := Read(again)
		require.NoError(t, err)
		assert.Equal(t, state.Records, repeated.Records)
		assert.Equal(t, len(again), repeated.Size)
	})
}
