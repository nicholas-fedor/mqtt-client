// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// connectionExchanges returns PINGREQ, PINGRESP, DISCONNECT and AUTH packets and their bytes.
func connectionExchanges() []exchange {
	method := &Properties{AuthenticationMethod: "SCRAM", AuthenticationData: Secret{}}
	methodBytes := wire.Properties(wire.Property(0x15, wire.Data("SCRAM")), wire.Property(0x16, wire.Data("")))

	return []exchange{
		{name: "PINGREQ", version: V5, packet: &PingReq{}, bytes: []byte{0xC0, 0}},
		{name: "PINGRESP", version: V311, packet: &PingResp{}, bytes: []byte{0xD0, 0}},
		{name: "DISCONNECT 5.0", version: V5, packet: &Disconnect{}, bytes: []byte{0xE0, 0}},
		{
			name: "DISCONNECT 5.0 with the will", version: V5,
			packet: &Disconnect{ReasonCode: DisconnectWithWill},
			bytes:  []byte{0xE0, 1, 4},
		},
		{
			name: "DISCONNECT 5.0 with properties", version: V5,
			packet: &Disconnect{ReasonCode: ServerMoved, Properties: &Properties{
				SessionExpiryInterval: new(uint32(0)), ServerReference: "other",
			}},
			bytes: wire.Packet(0xE0, []byte{0x9D}, wire.Properties(
				wire.Property(0x11, wire.U32(0)), wire.Property(0x1C, wire.Data("other")),
			)),
		},
		{name: "DISCONNECT 3.1.1", version: V311, packet: &Disconnect{}, bytes: []byte{0xE0, 0}},
		{
			name: "AUTH", version: V5,
			packet: &Auth{ReasonCode: ContinueAuthentication, Properties: method},
			bytes:  wire.Packet(0xF0, []byte{0x18}, methodBytes),
		},
		{
			name: "AUTH with a success", version: V5,
			packet: &Auth{Properties: method},
			bytes:  wire.Packet(0xF0, []byte{0}, methodBytes),
		},
	}
}

// TestConnection writes and reads each form of a PINGREQ, a PINGRESP, a DISCONNECT and an AUTH packet.
func TestConnection(t *testing.T) {
	t.Parallel()

	testExchanges(t, connectionExchanges())
}

// TestConnectionRefusedOnRead proves that one of these packets that breaks a rule is refused.
func TestConnectionRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"DISCONNECT with a body in 3.1.1", ErrMalformed, []byte{0xE0, 1, 0}, V311},
		{"DISCONNECT with an unknown success", ErrProtocol, []byte{0xE0, 1, 1}, V5},
		{"AUTH without a method", ErrProtocol, []byte{0xF0, 2, 0x18, 0}, V5},
		{"AUTH with a reason code and no properties", ErrProtocol, []byte{0xF0, 1, 0x18}, V5},
		{"AUTH in 3.1.1", ErrMalformed, []byte{0xF0, 0}, V311},
		{"PINGRESP with a body", ErrMalformed, []byte{0xD0, 1, 0}, V5},
		{"PINGREQ with a body", ErrMalformed, []byte{0xC0, 1, 0}, V5},
	})
}

// TestConnectionRefusedOnWrite proves that one of these packets that breaks a rule is not written.
func TestConnectionRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{
			"DISCONNECT with the will in 3.1.1", ErrUnsupported,
			&Disconnect{ReasonCode: DisconnectWithWill}, V311,
		},
		{"AUTH in 3.1.1", ErrUnsupported, &Auth{}, V311},
		{"AUTH without a method [MQTT-4.12.0-5]", ErrProtocol, &Auth{}, V5},
	})
}
