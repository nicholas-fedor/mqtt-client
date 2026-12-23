// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session_test

import (
	"cmp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// broker is a model of a broker that keeps its session.
type broker struct {
	// t is the test.
	t *testing.T
	// received holds the packet identifiers of the messages at QoS 2 that wait for their PUBREL packet.
	received map[uint16]bool
	// inFlight holds the packet identifiers that the client uses on this connection.
	inFlight map[uint16]bool
	// topic is the topic of the alias that the client uses on this connection, or empty.
	topic string
	// arrived holds the numbers of the messages in the order in which they came in.
	arrived []int
	// sending holds the messages to the client that are not acknowledged.
	sending []*outgoing
	// published counts the messages of the broker.
	published int
	// lastID is the packet identifier that was handed out last.
	lastID uint16
}

// outgoing is a message of the broker.
type outgoing struct {
	// publish is the message.
	publish *packet.Publish
	// released reports that the client has sent the PUBREC packet.
	released bool
}

// send sends a message from the broker, if its limit allows that.
func (b *broker) send(w *world) {
	if b.published == total || len(b.sending) == limit {
		return
	}

	used := func(message *outgoing) bool { return message.publish.PacketID == b.lastID }

	// A small range makes the broker use its identifiers again soon.
	b.lastID = b.lastID%(limit+1) + 1
	for slices.ContainsFunc(b.sending, used) {
		b.lastID = b.lastID%(limit+1) + 1
	}

	publish := numbered(b.published)
	publish.PacketID = b.lastID
	b.published++
	b.sending = append(b.sending, &outgoing{publish: publish})
	w.toClient = append(w.toClient, publish)
}

// handle acts on a packet of the client and returns the answer, if there is one.
func (b *broker) handle(received packet.Packet) packet.Packet {
	switch received := received.(type) {
	case *packet.Publish:
		return b.receive(received)
	case *packet.PubRel:
		delete(b.received, received.PacketID)
		delete(b.inFlight, received.PacketID)

		return &packet.PubComp{PacketID: received.PacketID}
	case *packet.PubRec:
		for _, message := range b.sending {
			message.released = message.released || message.publish.PacketID == received.PacketID
		}

		return &packet.PubRel{PacketID: received.PacketID}
	case *packet.PubAck:
		b.complete(received.PacketID)
	case *packet.PubComp:
		b.complete(received.PacketID)
	default:
		assert.Fail(b.t, "unexpected packet", "%+v", received.Type())
	}

	return nil
}

// receive takes a message of the client.
func (b *broker) receive(publish *packet.Publish) packet.Packet {
	assert.NotZero(b.t, publish.PacketID)
	assert.False(b.t, b.inFlight[publish.PacketID], "the packet identifier is in use")

	b.inFlight[publish.PacketID] = true
	b.topic = cmp.Or(publish.Topic, b.topic)
	assert.NotEmpty(b.t, b.topic, "the alias has no topic on this connection")
	assert.LessOrEqual(b.t, len(b.inFlight), limit, "too many messages")

	if publish.QoS == packet.AtLeastOnce {
		b.arrived = append(b.arrived, number(b.t, publish))
		delete(b.inFlight, publish.PacketID)

		return &packet.PubAck{PacketID: publish.PacketID}
	}

	if !b.received[publish.PacketID] {
		b.arrived = append(b.arrived, number(b.t, publish))
	}

	b.received[publish.PacketID] = true

	return &packet.PubRec{PacketID: publish.PacketID}
}

// complete ends the exchange of a message to the client.
func (b *broker) complete(id uint16) {
	b.sending = slices.DeleteFunc(b.sending, func(message *outgoing) bool { return message.publish.PacketID == id })
}
