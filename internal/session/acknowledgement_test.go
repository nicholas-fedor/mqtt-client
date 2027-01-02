// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestPublishAtLeastOnce proves the exchange of QoS 1 [MQTT-4.3.2-1, MQTT-4.3.2-2, MQTT-4.3.2-3].
func TestPublishAtLeastOnce(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	sent := rig.publish("a", packet.AtLeastOnce)

	rig.expect(message("a", packet.AtLeastOnce, 1))
	assert.Contains(t, rig.records, "message/1")
	assert.False(t, isDone(sent.Done()))

	properties := &packet.Properties{ReasonString: "nobody"}
	rig.handle(&packet.PubAck{PacketID: 1, ReasonCode: packet.NoMatchingSubscribers, Properties: properties})
	assertDelivered(t, sent)
	assert.Equal(t, Outcome{Code: packet.NoMatchingSubscribers, Properties: properties}, sent.Outcome())

	assert.True(t, rig.ready(), "the record has to go")
	rig.next()
	assert.NotContains(t, rig.records, "message/1")
}

// TestPublishExactlyOnce proves the exchange of QoS 2 [MQTT-4.3.3-1 to MQTT-4.3.3-5].
func TestPublishExactlyOnce(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	sent := rig.publish("a", packet.ExactlyOnce)

	rig.expect(message("a", packet.ExactlyOnce, 1))
	rig.handle(&packet.PubRec{PacketID: 1, ReasonCode: packet.NoMatchingSubscribers})
	assert.False(t, isDone(sent.Done()))
	rig.expect(&packet.PubRel{PacketID: 1})
	assert.Contains(t, rig.records, "message/1")

	// A broker can repeat its answer. The exchange goes on from there.
	rig.handle(&packet.PubRec{PacketID: 1})
	rig.expect(&packet.PubRel{PacketID: 1})

	rig.handle(&packet.PubComp{PacketID: 1})
	assertDelivered(t, sent)
	assert.Equal(t, packet.NoMatchingSubscribers, sent.Outcome().Code)
	rig.next()
	assert.NotContains(t, rig.records, "message/1")
}

// TestPublishRefused proves that a refusal ends the exchange, so that the message is not sent again
// [MQTT-4.4.0-2].
func TestPublishRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		answer packet.Packet
		name   string
		qos    packet.QoS
	}{
		{&packet.PubAck{PacketID: 1, ReasonCode: packet.QuotaExceeded}, "PUBACK", packet.AtLeastOnce},
		{&packet.PubRec{PacketID: 1, ReasonCode: packet.QuotaExceeded}, "PUBREC", packet.ExactlyOnce},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(*Terms) {})
			sent := rig.publish("a", test.qos)

			rig.next()
			rig.handle(test.answer)
			assertFailed(t, sent, errRefused)
			require.EqualError(t, sent.Outcome().Err, "refused: "+test.name+" Quota exceeded (0x97) a")

			rig.reconnect()
			rig.next()
			rig.expect()
			assert.Equal(t, []string{"client"}, keys(rig.records))
		})
	}
}

// TestUnknownAnswer proves that an answer without an exchange does no harm. The broker learns that the
// client does not know the packet identifier of a PUBREC packet.
func TestUnknownAnswer(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})

	rig.next()
	rig.handle(
		&packet.PubAck{PacketID: 7}, &packet.PubComp{PacketID: 7}, &packet.SubAck{PacketID: 7},
		&packet.PubRec{PacketID: 7, ReasonCode: packet.UnspecifiedError},
	)
	rig.expect()

	rig.handle(&packet.PubRec{PacketID: 7})
	rig.expect(&packet.PubRel{PacketID: 7, ReasonCode: packet.PacketIdentifierNotFound})

	rig = connected(t, func(terms *Terms) { terms.Version = packet.V311 })
	rig.next()
	rig.handle(&packet.PubRec{PacketID: 7})
	rig.expect(&packet.PubRel{PacketID: 7})
}

// TestUnexpectedAnswer proves that an answer that does not fit its exchange is a protocol error.
func TestUnexpectedAnswer(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})

	rig.publish("a", packet.AtLeastOnce)
	rig.publish("b", packet.ExactlyOnce)
	rig.publish("c", packet.ExactlyOnce)
	rig.subscribe(subscribeTo(0, "a", "b"))
	rig.next()
	rig.handle(&packet.PubRec{PacketID: 4})

	for name, received := range map[string]packet.Packet{
		"PUBREC at QoS 1":                 &packet.PubRec{PacketID: 2},
		"PUBACK at QoS 2":                 &packet.PubAck{PacketID: 3},
		"PUBCOMP before PUBREC":           &packet.PubComp{PacketID: 3},
		"PUBREC with a failure too late":  &packet.PubRec{PacketID: 4, ReasonCode: packet.UnspecifiedError},
		"UNSUBACK for a SUBSCRIBE packet": &packet.UnsubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0, 0}},
		"too few reason codes":            &packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0}},
		"packet for a broker":             &packet.PingReq{},
		"message":                         message("a", packet.AtMostOnce, 0),
	} {
		require.ErrorIs(t, rig.state.handle(received), packet.ErrProtocol, name)
	}
}

// TestReceivedAfterClose proves that the client does not end the exchange of a message that a later client
// goes on with. The broker would otherwise take the repeated message for a new one.
func TestReceivedAfterClose(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.publish("a", packet.ExactlyOnce)
	rig.next()
	rig.close(errStub)

	rig.handle(&packet.PubRec{PacketID: 1})
	rig.expect()

	next := rig.restart()
	next.begin()
	next.expect(repeated("a", packet.ExactlyOnce, 1))
}
