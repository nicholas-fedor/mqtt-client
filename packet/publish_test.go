// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// publishExchanges returns PUBLISH packets and their bytes.
func publishExchanges() []exchange {
	message, messageBytes := messageProperties()

	return []exchange{
		{
			name: "PUBLISH 5.0 at QoS 0", version: V5,
			packet: &Publish{Topic: "a/b", Payload: []byte("hi"), Retain: true},
			bytes:  wire.Packet(0x31, wire.Data("a/b"), []byte{0}, []byte("hi")),
		},
		{
			name: "PUBLISH 5.0 at QoS 1 with properties", version: V5,
			packet: &Publish{
				Topic: "a", Payload: []byte("hi"), QoS: AtLeastOnce, PacketID: 10, Properties: message,
			},
			bytes: wire.Packet(0x32, wire.Data("a"), wire.U16(10), wire.Properties(messageBytes), []byte("hi")),
		},
		{
			name: "PUBLISH 5.0 with an alias and identifiers", version: V5,
			packet: &Publish{
				Payload: []byte{}, QoS: ExactlyOnce, Duplicate: true, PacketID: 0xFFFF,
				Properties: &Properties{TopicAlias: 3, SubscriptionIdentifiers: []uint32{1, 268_435_455}},
			},
			bytes: wire.Packet(0x3C, wire.Data(""), wire.U16(0xFFFF),
				wire.Properties([]byte{0x0B, 1}, []byte{0x0B, 0xFF, 0xFF, 0xFF, 0x7F}, wire.Property(0x23, wire.U16(3)))),
		},
		{
			name: "PUBLISH 3.1.1", version: V311,
			packet: &Publish{Topic: "a/b", Payload: []byte{0}, QoS: AtLeastOnce, PacketID: 1},
			bytes:  wire.Packet(0x32, wire.Data("a/b"), wire.U16(1), []byte{0}),
		},
	}
}

// TestPublish writes and reads each form of a PUBLISH packet. That includes the absence of a packet identifier at
// QoS 0, MQTT-2.2.1-2.
func TestPublish(t *testing.T) {
	t.Parallel()

	testExchanges(t, publishExchanges())
}

// TestPublishRefusedOnRead proves that a PUBLISH packet that breaks a rule is refused.
func TestPublishRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"duplicate at QoS 0 [MQTT-3.3.1-2]", ErrMalformed, wire.Packet(0x38, wire.Data("a")), V311},
		{"QoS 3 [MQTT-3.3.1-4]", ErrMalformed, wire.Packet(0x36, wire.Data("a"), wire.U16(1)), V311},
		{"topic name with a wildcard [MQTT-3.3.2-2]", ErrMalformed, wire.Packet(0x30, wire.Data("a/+")), V311},
		{"topic name not UTF-8 [MQTT-1.5.4-1]", ErrMalformed, wire.Packet(0x30, wire.Data("\xff")), V311},
		{"topic name with a surrogate [MQTT-1.5.4-1]", ErrMalformed, wire.Packet(0x30, wire.Data("\xED\xA0\x80")), V311},
		{"topic name with a null [MQTT-1.5.4-2]", ErrMalformed, wire.Packet(0x30, wire.Data("a\x00")), V311},
		{"topic name missing [MQTT-3.3.2-1]", ErrMalformed, wire.Packet(0x30), V311},
		{"topic name empty in 3.1.1 [MQTT-4.7.3-1]", ErrProtocol, wire.Packet(0x30, wire.Data("")), V311},
		{"neither topic name nor alias", ErrProtocol, wire.Packet(0x30, wire.Data(""), []byte{0}), V5},
		{
			"topic alias 0 [MQTT-3.3.2-8]", ErrTopicAlias,
			wire.Packet(0x30, wire.Data("a"), wire.Properties(wire.Property(0x23, wire.U16(0)))), V5,
		},
		{"packet identifier 0 [MQTT-2.2.1-3]", ErrProtocol, wire.Packet(0x32, wire.Data("a"), wire.U16(0), []byte{0}), V5},
		{"packet identifier missing", ErrMalformed, wire.Packet(0x32, wire.Data("a")), V311},
	})
}

// TestPublishRefusedOnWrite proves that a PUBLISH packet that breaks a rule is not written.
func TestPublishRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"message at QoS 3 [MQTT-3.3.1-4]", ErrMalformed, &Publish{Topic: "a", QoS: 3, PacketID: 1}, V5},
		{"duplicate at QoS 0 [MQTT-3.3.1-2]", ErrMalformed, &Publish{Topic: "a", Duplicate: true}, V5},
		{"topic name not UTF-8 [MQTT-3.3.2-1]", ErrMalformed, &Publish{Topic: "\xff"}, V5},
		{"topic with a wildcard [MQTT-3.3.2-2]", ErrMalformed, &Publish{Topic: "a/#"}, V5},
		{"no topic", ErrProtocol, &Publish{}, V5},
		{"no packet identifier [MQTT-2.2.1-3]", ErrProtocol, &Publish{Topic: "a", QoS: 1}, V5},
	})
}
