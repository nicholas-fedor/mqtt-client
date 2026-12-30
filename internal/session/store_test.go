// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// lastingTerms are the terms of a connection whose session outlives it.
var lastingTerms = Terms{
	ClientID: "c", SendMaximum: 1, MaximumQoS: packet.ExactlyOnce, Version: packet.V5, Lasting: true,
}

// TestStoreFails proves that a batch does not go out when its changes cannot be stored, and that they are stored with
// the next one.
func TestStoreFails(t *testing.T) {
	t.Parallel()

	store := &memory{records: map[string][]byte{}, applying: errStub}
	session := New(Hooks{}, queueLimit, store)
	session.Begin(lastingTerms)

	_, err := session.Publish(t.Context(), message("a", packet.AtLeastOnce, 0))
	require.NoError(t, err)

	batch, err := session.Next([]byte("before"))
	require.ErrorIs(t, err, errStub)
	assert.Equal(t, "before", string(batch))
	assert.Empty(t, store.records)

	store.applying = nil

	require.NoError(t, session.Flush())
	assert.Equal(t, []string{"client", "message/1"}, keys(store.records))
}

// TestStoreClear proves that a session that is forgotten leaves nothing in the store.
func TestStoreClear(t *testing.T) {
	t.Parallel()

	store := &memory{records: map[string][]byte{}}
	session := New(Hooks{}, queueLimit, store)
	session.Begin(lastingTerms)
	session.End(errStub)
	assert.True(t, session.Resumable())

	require.NoError(t, session.Flush())
	assert.Equal(t, []string{"client"}, keys(store.records))

	require.NoError(t, session.Clear())
	assert.Empty(t, store.records)
	assert.False(t, session.Resumable())
}

// TestStoreLoad proves that a session goes on with the one in the store, and what keeps it from that.
func TestStoreLoad(t *testing.T) {
	t.Parallel()

	stored := map[string][]byte{"client": []byte("\x01c")}

	clientID, err := New(Hooks{}, queueLimit, &memory{records: stored}).Load()
	require.NoError(t, err)
	assert.Equal(t, "c", clientID)

	_, err = New(Hooks{}, queueLimit, &memory{loading: errStub}).Load()
	require.ErrorIs(t, err, errStub)

	_, err = New(Hooks{}, queueLimit, &memory{records: map[string][]byte{"other": {1}}}).Load()
	require.ErrorIs(t, err, ErrRecord)
}

// TestStoreMissing proves that a session without a store has nothing to load or to discard.
func TestStoreMissing(t *testing.T) {
	t.Parallel()

	session := New(Hooks{}, queueLimit, nil)

	clientID, err := session.Load()
	require.NoError(t, err)
	assert.Empty(t, clientID)

	clientID, err = session.Discard()
	require.NoError(t, err)
	assert.Empty(t, clientID)
}

// TestStoreDiscard proves that a clean start empties the store and names the client identifier that was in it.
//
// Damage to other records does not matter.
func TestStoreDiscard(t *testing.T) {
	t.Parallel()

	client := []byte("\x01c")

	// The order of a map is random, so with this many damaged records one of them almost always comes first.
	damaged := map[string][]byte{"client": client}
	for id := range uint16(100) {
		damaged[messageKey(id)] = []byte{0}
	}

	// The cases hold the records in the store, and the client identifier.
	for name, test := range map[string]struct {
		records map[string][]byte
		want    string
	}{
		"whole session":      {map[string][]byte{"client": client}, "c"},
		"damaged messages":   {damaged, "c"},
		"damaged identifier": {map[string][]byte{"client": {0}}, ""},
		"no identifier":      {map[string][]byte{"other": {0}}, ""},
		"nothing":            {map[string][]byte{}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store := &memory{records: test.records}
			session := New(Hooks{}, queueLimit, store)

			clientID, err := session.Discard()
			require.NoError(t, err)
			assert.Equal(t, test.want, clientID)
			assert.Empty(t, store.records)
			assert.False(t, session.Resumable())
		})
	}
}

// TestStoreDiscardFails proves that a clean start returns the errors of the store.
func TestStoreDiscardFails(t *testing.T) {
	t.Parallel()

	// The cases hold a store that cannot return its records, and one that cannot delete them.
	for name, store := range map[string]*memory{
		"loading":  {loading: errStub},
		"applying": {applying: errStub},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := New(Hooks{}, queueLimit, store).Discard()
			require.ErrorIs(t, err, errStub)
		})
	}
}
