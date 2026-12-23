// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package filestore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzReplay proves that no file makes the store fail in another way than with an error, and that what it
// reads can be written again.
func FuzzReplay(f *testing.F) {
	journal, _, sizes := journalOf(changes())
	f.Add(journal)
	f.Add(journal[:sizes[2]+5])
	f.Add([]byte(magic))

	f.Fuzz(func(t *testing.T, data []byte) {
		state, err := replay(data)
		if err != nil {
			require.ErrorIs(t, err, ErrCorrupt)

			return
		}

		assert.LessOrEqual(t, state.size, len(data))

		again, seed := newJournal()
		if len(state.records) > 0 {
			again = seed.appendFrame(again, state.records, nil)
		}

		repeated, err := replay(again)
		require.NoError(t, err)
		assert.Len(t, repeated.records, len(state.records))
	})
}
