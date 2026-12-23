// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// ackExchanges returns the four packets that acknowledge a message and their bytes.
func ackExchanges() []exchange {
	reason, reasonBytes := reasonProperties()

	return []exchange{
		{
			name: "PUBACK 5.0", version: V5,
			packet: &PubAck{PacketID: 1},
			bytes:  []byte{0x40, 2, 0, 1},
		},
		{
			name: "PUBACK 5.0 with a reason code", version: V5,
			packet: &PubAck{PacketID: 1, ReasonCode: QuotaExceeded},
			bytes:  []byte{0x40, 3, 0, 1, 0x97},
		},
		{
			name: "PUBACK 5.0 with properties", version: V5,
			packet: &PubAck{PacketID: 1, Properties: reason},
			bytes:  wire.Packet(0x40, wire.U16(1), []byte{0}, reasonBytes),
		},
		{
			name: "PUBACK 3.1.1", version: V311,
			packet: &PubAck{PacketID: 0x0102},
			bytes:  []byte{0x40, 2, 1, 2},
		},
		{
			name: "PUBREC", version: V5,
			packet: &PubRec{PacketID: 2, ReasonCode: NoMatchingSubscribers},
			bytes:  []byte{0x50, 3, 0, 2, 0x10},
		},
		{
			name: "PUBREL", version: V5,
			packet: &PubRel{PacketID: 2, ReasonCode: PacketIdentifierNotFound},
			bytes:  []byte{0x62, 3, 0, 2, 0x92},
		},
		{
			name: "PUBCOMP", version: V5,
			packet: &PubComp{PacketID: 2},
			bytes:  []byte{0x70, 2, 0, 2},
		},
	}
}

// TestAck writes and reads each form of the four packets that acknowledge a message.
func TestAck(t *testing.T) {
	t.Parallel()

	testExchanges(t, ackExchanges())
}

// TestAckRefusedOnRead proves that an acknowledgment that breaks a rule is refused.
func TestAckRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"PUBACK for packet identifier 0", ErrProtocol, []byte{0x40, 2, 0, 0}, V5},
		{"PUBACK with a reason code in 3.1.1", ErrMalformed, []byte{0x40, 3, 0, 1, 0}, V311},
		{"PUBACK with an unknown success [MQTT-3.4.2-1]", ErrProtocol, []byte{0x40, 3, 0, 1, 1}, V5},
		{"PUBCOMP with bytes after its properties", ErrMalformed, []byte{0x70, 5, 0, 1, 0, 0, 0}, V5},
	})
}

// TestAckRefusedOnWrite proves that an acknowledgment that breaks a rule is not written.
func TestAckRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"reason code in 3.1.1", ErrUnsupported, &PubAck{PacketID: 1, ReasonCode: NotAuthorized}, V311},
		{"reason string in 3.1.1", ErrUnsupported, &PubAck{PacketID: 1, Properties: &Properties{ReasonString: "no"}}, V311},
		{"PUBACK for packet identifier 0", ErrProtocol, &PubAck{}, V5},
	})
}
