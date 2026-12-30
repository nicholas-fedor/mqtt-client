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

// TestStoreDiscard proves that a clean start empties the store and names the client identifier that was in it. A
// session that cannot be read goes too.
func TestStoreDiscard(t *testing.T) {
	t.Parallel()

	store := &memory{records: map[string][]byte{"client": []byte("\x01c")}}
	session := New(Hooks{}, queueLimit, store)

	clientID, err := session.Discard()
	require.NoError(t, err)
	assert.Equal(t, "c", clientID)
	assert.Empty(t, store.records)
	assert.False(t, session.Resumable())

	store.records["other"] = []byte{0}
	clientID, err = session.Discard()
	require.NoError(t, err)
	assert.Empty(t, clientID)
	assert.Empty(t, store.records)

	store.loading = errStub
	_, err = session.Discard()
	require.ErrorIs(t, err, errStub)

	store.loading, store.applying = nil, errStub
	_, err = session.Discard()
	require.ErrorIs(t, err, errStub)
}
