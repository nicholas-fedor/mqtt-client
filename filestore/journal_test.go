// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package filestore

import (
	"bytes"
	"encoding/binary"
	"maps"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// change is an argument list of [Store.Apply].
type change struct {
	// save holds the records to write.
	save map[string][]byte
	// remove holds the keys of the records to delete.
	remove []string
}

// changes returns changes that write, replace and delete records.
func changes() []change {
	return []change{
		{save: map[string][]byte{"client": []byte("c"), "message/1": bytes.Repeat([]byte{7}, 200)}},
		{save: map[string][]byte{"message/2": {}}, remove: []string{"message/1", "unknown"}},
		{save: map[string][]byte{"client": []byte("d")}},
		{remove: []string{"message/2"}},
		{save: map[string][]byte{"message/3": []byte("last")}},
	}
}

// apply makes a change to records in memory.
func (c *change) apply(records map[string][]byte) {
	maps.Copy(records, c.save)

	for _, key := range c.remove {
		delete(records, key)
	}
}

// journalOf returns a journal with changes, with the records and the size of the journal after each one.
// The first entries are those of the empty journal.
func journalOf(changes []change) ([]byte, []map[string][]byte, []int) {
	journal, seed := newJournal()
	records := map[string][]byte{}
	states := make([]map[string][]byte, 1, 1+len(changes))
	sizes := make([]int, 1, 1+len(changes))
	states[0], sizes[0] = map[string][]byte{}, len(journal)

	for _, change := range changes {
		journal = seed.appendFrame(journal, change.save, change.remove)
		change.apply(records)

		states = append(states, maps.Clone(records))
		sizes = append(sizes, len(journal))
	}

	return journal, states, sizes
}

// TestReplayTorn proves that a crash in the middle of a write leaves the state before the change, whatever
// part of the change is on the disk and whatever follows it there.
func TestReplayTorn(t *testing.T) {
	t.Parallel()

	journal, states, sizes := journalOf(changes())
	stale, _, _ := journalOf(changes())

	for index := range len(sizes) - 1 {
		for end := sizes[index]; end < sizes[index+1]; end++ {
			for name, rest := range map[string][]byte{
				"nothing": nil, "zeros": make([]byte, 500), "an older journal": stale[sizes[0]:],
			} {
				state, err := replay(append(journal[:end:end], rest...))
				require.NoError(t, err, "%s after byte %d", name, end)
				assert.Equal(t, states[index], state.records, "%s after byte %d", name, end)
				assert.Equal(t, sizes[index], state.size, "%s after byte %d", name, end)
			}
		}
	}

	state, err := replay(journal)
	require.NoError(t, err)
	assert.Equal(t, states[len(states)-1], state.records)
}

// TestReplayDamage proves that damage before an intact change is an error, and that no damage gives other
// records than the ones that were stored.
func TestReplayDamage(t *testing.T) {
	t.Parallel()

	journal, states, sizes := journalOf(changes())
	last := len(sizes) - 2

	for position := range journal {
		damaged := bytes.Clone(journal)
		damaged[position] ^= 0x10

		state, err := replay(damaged)

		switch {
		case position >= sizes[last]:
			// Damage in the last change looks like a write that was cut short.
			require.NoError(t, err, "%+v", position)
			assert.Equal(t, states[last], state.records, "%+v", position)
		default:
			require.ErrorIs(t, err, ErrCorrupt, "%+v", position)
		}
	}
}

// TestReplayFrameInRecord proves that a frame in the content of a record does not count.
func TestReplayFrameInRecord(t *testing.T) {
	t.Parallel()

	inner, _, sizes := journalOf(changes())
	journal, states, outer := journalOf([]change{
		changes()[0], {save: map[string][]byte{"message/9": inner[sizes[0]:]}},
	})

	state, err := replay(journal[:outer[2]-1])
	require.NoError(t, err)
	assert.Equal(t, states[1], state.records)
}

// TestReplayRefusesTheBody proves that a frame with a valid checksum and other content is an error.
func TestReplayRefusesTheBody(t *testing.T) {
	t.Parallel()

	for name, body := range map[string][]byte{
		"unknown operation": {9, 1, 'a'},
		"no key":            {opRemove},
		"short key":         {opRemove, 2, 'a'},
		"no value":          {opSave, 1, 'a'},
		"short value":       {opSave, 1, 'a', 2, 'b'},
		"endless length":    append([]byte{opRemove}, bytes.Repeat([]byte{0xFF}, binary.MaxVarintLen64)...),
	} {
		journal, seed := newJournal()

		frame := make([]byte, frameHeader)
		binary.BigEndian.PutUint32(frame, uint32(len(body)))
		binary.BigEndian.PutUint32(frame[lengthSize:], seed.checksum(frame[:lengthSize]))
		binary.BigEndian.PutUint32(frame[2*lengthSize:], seed.checksum(body))

		_, err := replay(append(append(journal, frame...), body...))
		require.ErrorIs(t, err, ErrCorrupt, name)
	}
}

// TestFrameSize proves that a frame is never larger than the size that the store checks.
func TestFrameSize(t *testing.T) {
	t.Parallel()

	_, seed := newJournal()

	for index, change := range changes() {
		frame := seed.appendFrame(nil, change.save, change.remove)
		assert.LessOrEqual(t, int64(len(frame)), frameSize(change.save, change.remove), strconv.Itoa(index))
	}
}
