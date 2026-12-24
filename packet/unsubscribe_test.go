// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// unsubscribeExchanges returns UNSUBSCRIBE and UNSUBACK packets and their bytes.
func unsubscribeExchanges() []exchange {
	return []exchange{
		{
			name: "UNSUBSCRIBE 5.0", version: V5,
			packet: &Unsubscribe{PacketID: 1, Filters: []string{"a/b", "#"}},
			bytes:  wire.Packet(0xA2, wire.U16(1), []byte{0}, wire.Data("a/b"), wire.Data("#")),
		},
		{
			name: "UNSUBSCRIBE 3.1.1", version: V311,
			packet: &Unsubscribe{PacketID: 1, Filters: []string{"a/b"}},
			bytes:  wire.Packet(0xA2, wire.U16(1), wire.Data("a/b")),
		},
		{
			name: "UNSUBACK 5.0", version: V5,
			packet: &UnsubAck{PacketID: 1, ReasonCodes: []ReasonCode{0, NoSubscriptionExisted}},
			bytes:  []byte{0xB0, 5, 0, 1, 0, 0, 0x11},
		},
		{
			name: "UNSUBACK 3.1.1", version: V311,
			packet: &UnsubAck{PacketID: 1},
			bytes:  []byte{0xB0, 2, 0, 1},
		},
	}
}

// TestUnsubscribe writes and reads each form of an UNSUBSCRIBE and an UNSUBACK packet.
func TestUnsubscribe(t *testing.T) {
	t.Parallel()

	testExchanges(t, unsubscribeExchanges())
}

// TestUnsubscribeRefusedOnRead proves that an UNSUBSCRIBE or an UNSUBACK packet that breaks a rule is refused.
func TestUnsubscribeRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"UNSUBSCRIBE without a filter [MQTT-3.10.3-2]", ErrProtocol, wire.Packet(0xA2, wire.U16(1)), V311},
		{
			"UNSUBSCRIBE with a bad filter [MQTT-3.10.3-1]",
			ErrMalformed,
			wire.Packet(0xA2, wire.U16(1), wire.Data("a#")),
			V311,
		},
		{
			"UNSUBSCRIBE with packet identifier 0 [MQTT-2.3.1-1]", ErrProtocol,
			wire.Packet(0xA2, wire.U16(0), wire.Data("a")), V311,
		},
		{"UNSUBACK with a body in 3.1.1", ErrMalformed, []byte{0xB0, 3, 0, 1, 0}, V311},
		{"UNSUBACK without a reason code [MQTT-3.11.3-2]", ErrProtocol, []byte{0xB0, 3, 0, 1, 0}, V5},
	})
}

// TestUnsubscribeRefusedOnWrite proves that an UNSUBSCRIBE or an UNSUBACK packet that breaks a rule is not written.
func TestUnsubscribeRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"UNSUBSCRIBE without a filter [MQTT-3.10.3-2]", ErrProtocol, &Unsubscribe{PacketID: 1}, V5},
		{
			"topic filter not UTF-8 [MQTT-3.10.3-1]", ErrMalformed,
			&Unsubscribe{PacketID: 1, Filters: []string{"\xff"}}, V5,
		},
		{
			"UNSUBSCRIBE without a packet identifier [MQTT-2.3.1-1]", ErrProtocol,
			&Unsubscribe{Filters: []string{"a"}}, V311,
		},
		{"UNSUBACK without a reason code [MQTT-3.11.3-2]", ErrProtocol, &UnsubAck{PacketID: 1}, V5},
		{
			"UNSUBACK with a reason code in 3.1.1", ErrUnsupported,
			&UnsubAck{PacketID: 1, ReasonCodes: []ReasonCode{0}}, V311,
		},
	})
}
