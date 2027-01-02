// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestLinkBacklog proves that a broker that sends without reading cannot fill the memory with answers.
func TestLinkBacklog(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.ReceiveMaximum = 0 })

	var err error
	for err == nil {
		err = rig.state.handle(&packet.PubRel{PacketID: 1})
	}

	require.ErrorIs(t, err, errBacklog)
	assert.LessOrEqual(t, len(rig.link.answers), maxAnswers+10)
}

// TestLinkTooSmall proves that a broker whose packet limit has no room for an answer ends the connection.
func TestLinkTooSmall(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.publish("a", packet.ExactlyOnce)
	rig.next()
	rig.handle(&packet.PubRec{PacketID: 1})
	rig.acknowledge(rig.receive(message("b", packet.ExactlyOnce, 2)))
	working := rig.receive(message("b", packet.AtLeastOnce, 3))
	rig.next()

	rig.terms.MaximumPacketSize = 3
	rig.reconnect()
	assert.True(t, rig.ready())

	sent, changes, err := rig.state.next(nil, rig.now)
	require.ErrorIs(t, err, packet.ErrTooLarge)
	assert.Empty(t, sent)
	assert.Empty(t, changes)

	require.ErrorIs(t, rig.state.handle(&packet.PubRel{PacketID: 9}), packet.ErrTooLarge)

	_, err = rig.state.receive(repeated("b", packet.AtLeastOnce, 3))
	require.ErrorIs(t, err, packet.ErrTooLarge)
	require.NoError(t, rig.state.acknowledge(working, packet.Success, ""), "the application has done nothing wrong")

	rig.terms.MaximumPacketSize = 0
	rig.reconnect()
	assert.Len(t, rig.next(), 1)
}

// TestLinkNotStored proves that a session without a store has no changes.
func TestLinkNotStored(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	rig.state = newState(rig.hooks(), queueLimit, false)
	rig.begin()

	rig.publish("a", packet.AtLeastOnce)

	_, changes, err := rig.state.next(nil, rig.now)
	require.NoError(t, err)
	assert.Empty(t, changes)
}

// TestLinkFailedBeforeAMessage proves that the application gets a message that arrived while the connection
// was about to end. The broker sends it again on the next one.
func TestLinkFailedBeforeAMessage(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()
	rig.link.failure = errBacklog

	_, err := rig.state.receive(message("a", packet.AtLeastOnce, 1))
	require.ErrorIs(t, err, errBacklog)

	rig.reconnect()
	rig.next()

	delivery := rig.receive(repeated("a", packet.AtLeastOnce, 1))
	require.NotNil(t, delivery)
	rig.acknowledge(delivery)
	rig.expect(&packet.PubAck{PacketID: 1})
}
