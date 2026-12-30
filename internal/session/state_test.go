// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestClear proves that a session can be forgotten with everything that is stored.
func TestClear(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	sent := rig.publish("a", packet.AtLeastOnce)

	rig.subscribe(subscribeTo(0, "a"))
	rig.next()
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0}})
	rig.acknowledge(rig.receive(message("b", packet.ExactlyOnce, 1)))
	rig.next()
	assert.Equal(t, []string{"client", "delivery/1", "message/2", "subscription/a"}, keys(rig.records))
	assert.Equal(t, "c", rig.clientID)

	rig.end(errStub)
	rig.clear()
	assertFailed(t, sent, ErrLost)
	assert.Empty(t, rig.clientID)
	assert.True(t, rig.ready())
	assert.Empty(t, rig.next())
	assert.Empty(t, rig.records)

	rig.terms.Present = false
	rig.begin()
	rig.expect()
}

// TestClearRenewal proves that a subscription that is being renewed is forgotten too.
func TestClearRenewal(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.subscribe(subscribeTo(0, "a"))
	rig.next()
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0}})

	rig.terms.Present = false
	rig.reconnect()
	rig.end(errStub)
	rig.clear()
	rig.begin()
	rig.expect()
	assert.Equal(t, []string{"client"}, keys(rig.records))
}

// TestNotLasting proves that the stored session goes when the broker keeps it no longer than the
// connection.
func TestNotLasting(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.publish("a", packet.AtLeastOnce)
	rig.next()
	assert.Len(t, rig.records, 2)

	rig.terms.Lasting = false
	rig.reconnect()
	rig.expect(repeated("a", packet.AtLeastOnce, 1))
	assert.Empty(t, rig.records)
	assert.Empty(t, rig.clientID)
}

// TestRestore proves that changes that could not be stored are stored with the next ones.
func TestRestore(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.publish("a", packet.AtLeastOnce)
	rig.publish("b", packet.AtLeastOnce)

	_, changes, err := rig.state.next(nil, rig.now)
	require.NoError(t, err)
	rig.handle(&packet.PubAck{PacketID: 1})
	rig.restore(changes)
	rig.next()
	assert.Equal(t, []string{"client", "message/2"}, keys(rig.records))
}

// TestNextWithoutConnection proves that nothing is sent without a connection.
func TestNextWithoutConnection(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	rig.publish("a", packet.AtMostOnce)
	rig.subscribe(subscribeTo(0, "a"))
	assert.False(t, rig.ready())

	sent, changes, err := rig.state.next([]byte{1}, rig.now)
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, sent)
	assert.Empty(t, changes)
}

// TestAfterClose proves that nothing starts once the session is closed, and that what is stored stays for a
// later client.
func TestAfterClose(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	delivery, err := rig.state.receive(message("a", packet.ExactlyOnce, 1))
	require.NoError(t, err)
	require.NoError(t, rig.state.acknowledge(delivery, packet.Success, ""))
	rig.next()

	next := rig.restart()
	stored := keys(next.records)

	next.close(errStub)
	next.begin()

	_, err = next.state.publish(message("b", packet.AtLeastOnce, 0), next.now)
	require.ErrorIs(t, err, errStub)

	for _, request := range []*Request{
		next.subscribe(subscribeTo(0, "a")), next.unsubscribe(&packet.Unsubscribe{Filters: []string{"a"}}),
	} {
		require.True(t, isDone(request.Done()))
		require.ErrorIs(t, request.Answer().Err, errStub)
	}

	next.end(errStub)
	next.expect()
	assert.Equal(t, stored, keys(next.records))
}
