// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// receive passes a message of the broker to the session and returns what the application gets.
func (r *rig) receive(publish *packet.Publish) *Delivery {
	r.t.Helper()

	delivery, err := r.state.receive(publish)
	require.NoError(r.t, err)

	return delivery
}

// acknowledge tells the session that the application is done with messages.
func (r *rig) acknowledge(deliveries ...*Delivery) {
	r.t.Helper()

	for _, delivery := range deliveries {
		require.NoError(r.t, r.state.acknowledge(delivery, packet.Success, ""))
	}
}

// TestReceive proves the exchange at each QoS [MQTT-3.3.4-1, MQTT-4.3.2-4, MQTT-4.3.3-8, MQTT-4.3.3-11].
func TestReceive(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()

	plain := rig.receive(message("a", packet.AtMostOnce, 0))
	rig.acknowledge(plain)
	rig.expect()

	once := rig.receive(message("b", packet.AtLeastOnce, 1))
	rig.expect()
	rig.acknowledge(once, once)
	rig.expect(&packet.PubAck{PacketID: 1})
	assert.Empty(t, rig.inbox.deliveries)

	exactly := rig.receive(message("c", packet.ExactlyOnce, 1))
	rig.expect()
	rig.acknowledge(exactly, exactly)
	rig.expect(&packet.PubRec{PacketID: 1})
	assert.Contains(t, rig.records, "delivery/1")

	rig.handle(&packet.PubRel{PacketID: 1})
	rig.expect(&packet.PubComp{PacketID: 1})
	assert.NotContains(t, rig.records, "delivery/1")
	assert.Empty(t, rig.inbox.deliveries)
	assert.Zero(t, rig.inbox.active)
}

// TestReceiveOrder proves that the answers for each QoS keep the order in which the messages arrived
// [MQTT-4.6.0-2, MQTT-4.6.0-3].
func TestReceiveOrder(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()

	first := rig.receive(message("a", packet.AtLeastOnce, 1))
	second := rig.receive(message("b", packet.AtLeastOnce, 2))
	third := rig.receive(message("c", packet.ExactlyOnce, 3))
	fourth := rig.receive(message("d", packet.ExactlyOnce, 4))

	rig.acknowledge(second, fourth)
	rig.expect()
	rig.acknowledge(third)
	rig.expect(&packet.PubRec{PacketID: 3}, &packet.PubRec{PacketID: 4})
	rig.acknowledge(first)
	rig.expect(&packet.PubAck{PacketID: 1}, &packet.PubAck{PacketID: 2})
}

// TestReceiveRefused proves that a refusal ends the exchange, so that the packet identifier belongs to a
// new message from then on [MQTT-4.3.3-9].
func TestReceiveRefused(t *testing.T) {
	t.Parallel()

	for name, qos := range map[string]packet.QoS{"QoS 1": packet.AtLeastOnce, "QoS 2": packet.ExactlyOnce} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(*Terms) {})
			rig.next()

			refused := rig.receive(message("a", qos, 1))
			require.NoError(t, rig.state.acknowledge(refused, packet.QuotaExceeded, "full"))

			properties := &packet.Properties{ReasonString: "full"}
			if qos == packet.AtLeastOnce {
				rig.expect(&packet.PubAck{PacketID: 1, ReasonCode: packet.QuotaExceeded, Properties: properties})
			} else {
				rig.expect(&packet.PubRec{PacketID: 1, ReasonCode: packet.QuotaExceeded, Properties: properties})
			}

			assert.NotContains(t, rig.records, "delivery/1")
			assert.NotNil(t, rig.receive(repeated("b", qos, 1)))
		})
	}
}

// TestReceiveRefusedIn311 proves that a refusal is an error on a connection that cannot carry it. The
// message can still be acknowledged.
func TestReceiveRefusedIn311(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.Version = packet.V311 })
	rig.next()

	delivery := rig.receive(message("a", packet.AtLeastOnce, 1))
	require.ErrorIs(t, rig.state.acknowledge(delivery, packet.NotAuthorized, ""), packet.ErrUnsupported)
	require.ErrorIs(t, rig.state.acknowledge(delivery, packet.Success, "done"), packet.ErrUnsupported)
	rig.expect()
	rig.acknowledge(delivery)
	rig.expect(&packet.PubAck{PacketID: 1})
}

// TestReceiveRefusedBefore311 proves that a refusal that could not be sent in time becomes an
// acknowledgement when the next connection cannot carry it.
func TestReceiveRefusedBefore311(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()
	rig.receive(message("a", packet.AtLeastOnce, 1))

	refused := rig.receive(message("b", packet.AtLeastOnce, 2))
	require.NoError(t, rig.state.acknowledge(refused, packet.NotAuthorized, "no"))
	rig.expect()

	rig.terms.Version = packet.V311
	rig.reconnect()
	assert.Nil(t, rig.receive(repeated("b", packet.AtLeastOnce, 2)))
	rig.expect(&packet.PubAck{PacketID: 2})
}

// TestReceiveReasonTooLong proves that a reason string that the broker has no room for is left out
// [MQTT-3.4.2-2, MQTT-3.5.2-2].
func TestReceiveReasonTooLong(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.MaximumPacketSize = 50 })
	rig.next()

	delivery := rig.receive(message("a", packet.AtLeastOnce, 1))
	require.NoError(t, rig.state.acknowledge(delivery, packet.NotAuthorized, strings.Repeat("a", 50)))
	rig.expect(&packet.PubAck{PacketID: 1, ReasonCode: packet.NotAuthorized})
}

// TestReceiveTwice proves that a message at QoS 2 reaches the application once, however often the broker
// sends it [MQTT-4.3.3-10, MQTT-4.3.3-12].
func TestReceiveTwice(t *testing.T) {
	t.Parallel()

	for name, resume := range map[string]func(rig *rig) *rig{
		"same connection": func(rig *rig) *rig { return rig },
		"next connection": func(rig *rig) *rig { rig.reconnect(); return rig },
		"restart":         func(rig *rig) *rig { next := rig.restart(); next.begin(); return next },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(*Terms) {})
			rig.next()
			rig.acknowledge(rig.receive(message("a", packet.ExactlyOnce, 1)))
			rig.expect(&packet.PubRec{PacketID: 1})

			rig = resume(rig)
			rig.next()
			assert.Nil(t, rig.receive(repeated("a", packet.ExactlyOnce, 1)))
			rig.expect(&packet.PubRec{PacketID: 1})
			assert.Nil(t, rig.receive(message("a", packet.ExactlyOnce, 1)), "without the duplicate flag")
			rig.expect(&packet.PubRec{PacketID: 1})
			assert.Equal(t, 1, rig.inbox.active)

			rig.handle(&packet.PubRel{PacketID: 1})
			rig.expect(&packet.PubComp{PacketID: 1})
			assert.NotNil(t, rig.receive(message("b", packet.ExactlyOnce, 1)))
			assert.Equal(t, 1, rig.inbox.active)
		})
	}
}

// TestReceiveUnknownRelease proves that the client completes an exchange that it does not know.
func TestReceiveUnknownRelease(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		version packet.Version
		want    packet.ReasonCode
	}{
		"5.0": {packet.V5, packet.PacketIdentifierNotFound}, "3.1.1": {packet.V311, packet.Success},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(terms *Terms) { terms.Version = test.version })
			rig.next()
			rig.handle(&packet.PubRel{PacketID: 1})
			rig.expect(&packet.PubComp{PacketID: 1, ReasonCode: test.want})
		})
	}
}

// TestReceiveReleasedInQueue proves that a PUBREL packet ends an exchange whose repeated message still
// waits behind another one.
func TestReceiveReleasedInQueue(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()
	rig.acknowledge(rig.receive(message("a", packet.ExactlyOnce, 1)))
	rig.next()

	second := rig.receive(message("b", packet.ExactlyOnce, 2))
	assert.Nil(t, rig.receive(repeated("a", packet.ExactlyOnce, 1)))
	assert.Nil(t, rig.receive(repeated("a", packet.ExactlyOnce, 1)))
	rig.expect()
	rig.handle(&packet.PubRel{PacketID: 1})
	rig.expect(&packet.PubComp{PacketID: 1})
	rig.acknowledge(second)
	rig.expect(&packet.PubRec{PacketID: 2})
}

// TestReceiveWhileHandling proves that a message that the application still works on is not handed over
// again when the broker repeats it on the next connection.
func TestReceiveWhileHandling(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	working, finished := rig.receive(message("a", packet.AtLeastOnce, 1)), rig.receive(message("b", packet.ExactlyOnce, 2))
	replaced := rig.receive(message("c", packet.AtLeastOnce, 3))

	rig.end(errStub)
	rig.acknowledge(finished)
	rig.begin()
	rig.next()

	assert.Nil(t, rig.receive(repeated("a", packet.AtLeastOnce, 1)))
	rig.expect()
	assert.Nil(t, rig.receive(repeated("b", packet.ExactlyOnce, 2)))
	rig.expect(&packet.PubRec{PacketID: 2})
	rig.acknowledge(working)
	rig.expect(&packet.PubAck{PacketID: 1})

	// The broker has given the identifier to another message.
	next := rig.receive(message("d", packet.AtLeastOnce, 3))
	require.NotNil(t, next)
	rig.acknowledge(replaced)
	rig.expect()
	rig.acknowledge(next)
	rig.expect(&packet.PubAck{PacketID: 3})
}

// TestReceiveAfterTheSession proves that an acknowledgement goes nowhere when the session of its message
// is gone.
func TestReceiveAfterTheSession(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(terms *Terms){
		"lost":        func(terms *Terms) { terms.Present = false },
		"not lasting": func(terms *Terms) { terms.Lasting = false },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, change)
			old := rig.receive(message("a", packet.ExactlyOnce, 1))

			rig.reconnect()
			rig.next()
			rig.acknowledge(old)
			rig.expect()
			assert.NotNil(t, rig.receive(repeated("b", packet.ExactlyOnce, 1)))
		})
	}
}

// TestReceiveLimit proves that a broker that sends more messages than it may is told so. Each connection
// counts for itself.
func TestReceiveLimit(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.ReceiveMaximum = 2 })
	rig.acknowledge(rig.receive(message("a", packet.ExactlyOnce, 1)))
	rig.receive(message("b", packet.AtLeastOnce, 2))
	rig.receive(message("c", packet.AtMostOnce, 0))

	_, err := rig.state.receive(message("d", packet.AtLeastOnce, 3))
	require.ErrorIs(t, err, packet.ErrReceiveMaximum)

	rig.reconnect()
	assert.NotNil(t, rig.receive(repeated("d", packet.AtLeastOnce, 3)), "the application did not get it before")
	assert.NotNil(t, rig.receive(message("e", packet.AtLeastOnce, 4)))

	_, err = rig.state.receive(repeated("b", packet.AtLeastOnce, 2))
	require.ErrorIs(t, err, packet.ErrReceiveMaximum)

	rig = connected(t, func(terms *Terms) { terms.ReceiveMaximum = 0 })
	for id := range uint16(100) {
		rig.receive(message("a", packet.AtLeastOnce, id+1))
	}
}

// TestReceiveIdentifierInUse proves that a new message cannot take the identifier of one that is under
// way.
func TestReceiveIdentifierInUse(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.receive(message("a", packet.AtLeastOnce, 1))

	for _, publish := range []*packet.Publish{
		message("b", packet.AtLeastOnce, 1), repeated("b", packet.ExactlyOnce, 1),
	} {
		_, err := rig.state.receive(publish)
		require.ErrorIs(t, err, packet.ErrProtocol)
	}
}

// TestReceiveAlias proves that a topic alias stands for the topic that the broker last sent with it, on
// one connection only.
func TestReceiveAlias(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.ReceiveAliases = 3 })
	aliased := func(topic string, alias uint16) *packet.Publish {
		return &packet.Publish{Topic: topic, Properties: &packet.Properties{TopicAlias: alias}}
	}

	topic := func(sent string, alias uint16) string {
		publish := aliased(sent, alias)
		rig.receive(publish)

		return publish.Topic
	}

	assert.Equal(t, "a", topic("a", 3))
	assert.Equal(t, "b", topic("b", 1))
	assert.Equal(t, "a", topic("", 3))
	assert.Equal(t, "c", topic("c", 3))
	assert.Equal(t, "c", topic("", 3))

	_, err := rig.state.receive(aliased("", 2))
	require.ErrorIs(t, err, packet.ErrProtocol)

	_, err = rig.state.receive(aliased("a", 4))
	require.ErrorIs(t, err, packet.ErrTopicAlias)

	rig.reconnect()

	_, err = rig.state.receive(aliased("", 3))
	require.ErrorIs(t, err, packet.ErrProtocol)
}

// TestReceiveOnceBefore311 proves that a message at QoS 2 whose refusal becomes an acknowledgement reaches
// the application once [MQTT-4.3.3-2].
func TestReceiveOnceBefore311(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()
	rig.receive(message("a", packet.ExactlyOnce, 1))

	refused := rig.receive(message("b", packet.ExactlyOnce, 2))
	require.NoError(t, rig.state.acknowledge(refused, packet.NotAuthorized, "no"))

	rig.terms.Version = packet.V311
	rig.reconnect()
	rig.next()

	for range 2 {
		assert.Nil(t, rig.receive(repeated("b", packet.ExactlyOnce, 2)))
		rig.expect(&packet.PubRec{PacketID: 2})
		assert.Contains(t, rig.records, "delivery/2")
		rig.reconnect()
		rig.next()
	}

	rig.handle(&packet.PubRel{PacketID: 2})
	rig.expect(&packet.PubComp{PacketID: 2})
	assert.NotContains(t, rig.records, "delivery/2")
}

// TestAcknowledgeOutOfOrder proves that a message at QoS 2 is stored when the application acknowledges it, also
// while the answer waits for that of an earlier message. A later client does not get the message again.
func TestAcknowledgeOutOfOrder(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.receive(message("a", packet.ExactlyOnce, 1))
	rig.acknowledge(rig.receive(message("b", packet.ExactlyOnce, 2)))
	assert.Empty(t, rig.next())
	assert.Equal(t, []string{"client", "delivery/2"}, keys(rig.records))

	next := rig.restart()
	next.begin()
	next.next()
	first := next.receive(repeated("a", packet.ExactlyOnce, 1))
	assert.Nil(t, next.receive(repeated("b", packet.ExactlyOnce, 2)))
	next.acknowledge(first)
	next.expect(&packet.PubRec{PacketID: 1}, &packet.PubRec{PacketID: 2})
}

// TestAcknowledgeWithoutConnection proves that a message at QoS 2 that the application acknowledges between two
// connections does not reach a later client again. A refusal is not stored, so the later client decides anew.
func TestAcknowledgeWithoutConnection(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	accepted := rig.receive(message("a", packet.ExactlyOnce, 1))
	refused := rig.receive(message("b", packet.ExactlyOnce, 2))
	once := rig.receive(message("c", packet.AtLeastOnce, 3))
	rig.next()
	rig.end(errStub)

	rig.acknowledge(accepted, once)
	require.NoError(t, rig.state.acknowledge(refused, packet.NotAuthorized, ""))
	rig.next()
	assert.Equal(t, []string{"client", "delivery/1"}, keys(rig.records))

	next := rig.restart()
	next.begin()
	next.next()
	assert.Nil(t, next.receive(repeated("a", packet.ExactlyOnce, 1)))
	next.expect(&packet.PubRec{PacketID: 1})
	assert.NotNil(t, next.receive(repeated("b", packet.ExactlyOnce, 2)))
	next.handle(&packet.PubRel{PacketID: 1})
	next.expect(&packet.PubComp{PacketID: 1})
	assert.Equal(t, []string{"client"}, keys(next.records))

	// The client that is still there answers in the same way.
	rig.begin()
	rig.next()
	assert.Nil(t, rig.receive(repeated("a", packet.ExactlyOnce, 1)))
	assert.Nil(t, rig.receive(repeated("b", packet.ExactlyOnce, 2)))
	rig.expect(&packet.PubRec{PacketID: 1}, &packet.PubRec{PacketID: 2, ReasonCode: packet.NotAuthorized})
}
