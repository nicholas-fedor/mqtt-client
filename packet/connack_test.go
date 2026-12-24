// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// connAckExchanges returns CONNACK packets and their bytes.
func connAckExchanges() []exchange {
	reason, reasonBytes := reasonProperties()

	return []exchange{
		{
			name: "CONNACK 5.0", version: V5,
			packet: &ConnAck{SessionPresent: true, Properties: &Properties{
				SessionExpiryInterval: new(uint32(5)), AssignedClientIdentifier: "auto", ServerKeepAlive: new(uint16(0)),
				AuthenticationMethod: "SCRAM", AuthenticationData: []byte("end"), ResponseInformation: "base",
				ServerReference: "other", ReasonString: "hi", ReceiveMaximum: 1, TopicAliasMaximum: 2,
				MaximumQoS: new(AtLeastOnce), RetainAvailable: new(false),
				UserProperties:    []UserProperty{{Key: "k", Value: ""}},
				MaximumPacketSize: 9, WildcardSubscriptionAvailable: new(true),
				SubscriptionIdentifiersAvailable: new(false), SharedSubscriptionAvailable: new(true),
			}},
			bytes: wire.Packet(0x20, []byte{1, 0}, wire.Properties(
				wire.Property(0x11, wire.U32(5)), wire.Property(0x12, wire.Data("auto")), wire.Property(0x13, wire.U16(0)),
				wire.Property(0x15, wire.Data("SCRAM")), wire.Property(0x16, wire.Data("end")),
				wire.Property(0x1A, wire.Data("base")), wire.Property(0x1C, wire.Data("other")),
				wire.Property(0x1F, wire.Data("hi")), wire.Property(0x21, wire.U16(1)), wire.Property(0x22, wire.U16(2)),
				[]byte{0x24, 1}, []byte{0x25, 0}, wire.Pair("k", ""),
				wire.Property(0x27, wire.U32(9)), []byte{0x28, 1}, []byte{0x29, 0}, []byte{0x2A, 1},
			)),
		},
		{
			name: "CONNACK 5.0 with a refusal", version: V5,
			packet: &ConnAck{ReasonCode: Banned, Properties: reason},
			bytes:  wire.Packet(0x20, []byte{0, 0x8A}, reasonBytes),
		},
		{
			name: "CONNACK 3.1.1", version: V311,
			packet: &ConnAck{SessionPresent: true},
			bytes:  []byte{0x20, 2, 1, 0},
		},
		{
			name: "CONNACK 3.1.1 with a refusal", version: V311,
			packet: &ConnAck{ReasonCode: NotAuthorized},
			bytes:  []byte{0x20, 2, 0, 5},
		},
	}
}

// TestConnAck writes and reads each form of a CONNACK packet.
func TestConnAck(t *testing.T) {
	t.Parallel()

	testExchanges(t, connAckExchanges())
}

// TestConnAckRefusedOnRead proves that a CONNACK packet that breaks a rule is refused.
func TestConnAckRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"reserved acknowledge flags [MQTT-3.2.2-1]", ErrMalformed, []byte{0x20, 2, 2, 0}, V311},
		{"session present with a refusal [MQTT-3.2.2-6]", ErrProtocol, []byte{0x20, 3, 1, 0x87, 0}, V5},
		{"session present with a refusal in 3.1.1 [MQTT-3.2.2-4]", ErrProtocol, []byte{0x20, 2, 1, 5}, V311},
		{"reserved return code", ErrProtocol, []byte{0x20, 2, 0, 6}, V311},
		{"acceptance in the format of 3.1.1", ErrMalformed, []byte{0x20, 2, 0, 0}, V5},
		{"reason code of another packet", ErrProtocol, []byte{0x20, 3, 0, 0x10, 0}, V5},
		{"CONNACK without a body", ErrMalformed, []byte{0x20, 0}, V5},
	})
}

// TestConnAckRefusedOnWrite proves that a CONNACK packet that breaks a rule is not written.
func TestConnAckRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{
			"session present with a refusal", ErrProtocol,
			&ConnAck{SessionPresent: true, ReasonCode: Banned}, V5,
		},
		{"refusal that 3.1.1 does not have", ErrUnsupported, &ConnAck{ReasonCode: Banned}, V311},
	})
}
