// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// connectExchanges returns CONNECT packets and their bytes.
func connectExchanges() []exchange {
	will, willBytes := messageProperties(wire.Property(0x18, wire.U32(30)))
	will.WillDelayInterval = 30

	return []exchange{
		{
			name: "CONNECT 5.0 without anything", version: V5,
			packet: &Connect{Version: V5},
			bytes:  wire.Packet(0x10, wire.Data("MQTT"), []byte{5, 0}, wire.U16(0), []byte{0}, wire.Data("")),
		},
		{
			name: "CONNECT 5.0 with everything", version: V5,
			packet: &Connect{
				Version: V5, CleanStart: true, KeepAlive: 60, ClientID: "id", Username: new("user"),
				Password: Secret("pass"),
				Will: &Will{
					Topic: "will", Payload: []byte("gone"), QoS: ExactlyOnce, Retain: true, Properties: will,
				},
				Properties: &Properties{
					SessionExpiryInterval: new(uint32(0xFFFFFFFF)), AuthenticationMethod: "SCRAM",
					AuthenticationData: []byte{1}, RequestProblemInformation: new(false),
					RequestResponseInformation: true, ReceiveMaximum: 10, TopicAliasMaximum: 20,
					MaximumPacketSize: 1000, UserProperties: []UserProperty{{Key: "k", Value: "v"}},
				},
			},
			bytes: wire.Packet(
				0x10, wire.Data("MQTT"), []byte{5, 0b1111_0110}, wire.U16(60),
				wire.Properties(
					wire.Property(0x11, wire.U32(0xFFFFFFFF)), wire.Property(0x15, wire.Data("SCRAM")),
					wire.Property(0x16, wire.Data([]byte{1})), []byte{0x17, 0}, []byte{0x19, 1},
					wire.Property(0x21, wire.U16(10)), wire.Property(0x22, wire.U16(20)),
					wire.Pair("k", "v"), wire.Property(0x27, wire.U32(1000)),
				),
				wire.Data("id"), wire.Properties(willBytes), wire.Data("will"), wire.Data("gone"),
				wire.Data("user"), wire.Data("pass"),
			),
		},
		{
			name: "CONNECT 5.0 with a password alone", version: V5,
			packet: &Connect{Version: V5, Password: Secret("token")},
			bytes: wire.Packet(
				0x10, wire.Data("MQTT"), []byte{5, 0x40}, wire.U16(0), []byte{0}, wire.Data(""), wire.Data("token"),
			),
		},
		{
			name: "CONNECT 3.1.1 with an empty user name", version: V311,
			packet: &Connect{Version: V311, CleanStart: true, Username: new(""), Password: Secret("token")},
			bytes: wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 0b1100_0010}, wire.U16(0),
				wire.Data(""), wire.Data(""), wire.Data("token")),
		},
		{
			name: "CONNECT 3.1.1", version: V311,
			packet: &Connect{
				Version: V311, CleanStart: true, KeepAlive: 10, Username: new("user"), Password: Secret{},
				Will: &Will{Topic: "will", Payload: []byte{}, QoS: AtLeastOnce},
			},
			bytes: wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 0b1100_1110}, wire.U16(10),
				wire.Data(""), wire.Data("will"), wire.Data(""), wire.Data("user"), wire.Data("")),
		},
	}
}

// TestConnect writes and reads each form of a CONNECT packet. That covers the order and the presence of
// its fields, MQTT-3.1.2-9, MQTT-3.1.2-16 to 19, MQTT-3.1.3-1 and MQTT-3.1.3-3.
func TestConnect(t *testing.T) {
	t.Parallel()

	testExchanges(t, connectExchanges())
}

// TestConnectRefusedOnRead proves that a CONNECT packet that breaks a rule is refused.
func TestConnectRefusedOnRead(t *testing.T) {
	t.Parallel()

	connect := func(level, flags byte, rest ...[]byte) []byte {
		fields := [][]byte{wire.Data("MQTT"), {level, flags}, wire.U16(0)}
		if level == 5 {
			fields = append(fields, []byte{0})
		}

		return wire.Packet(0x10, append(append(fields, wire.Data("id")), rest...)...)
	}
	will := [][]byte{{0}, wire.Data("will"), wire.Data("")}

	testRefusedBytes(t, []refusedBytes{
		{
			"protocol name [MQTT-3.1.2-1]",
			ErrVersion,
			wire.Packet(0x10, wire.Data("MQIsdp"), []byte{4, 0}, wire.U16(0), wire.Data("id")),
			0,
		},
		{"protocol level [MQTT-3.1.2-2]", ErrVersion, connect(3, 0), 0},
		{"reserved connect flag [MQTT-3.1.2-3]", ErrMalformed, connect(5, 0x01), 0},
		{"will QoS without a will [MQTT-3.1.2-11]", ErrMalformed, connect(5, 0x08), 0},
		{"will retain without a will [MQTT-3.1.2-13]", ErrMalformed, connect(5, 0x20), 0},
		{"will at QoS 3 [MQTT-3.1.2-12]", ErrMalformed, connect(5, 0x1C, will...), 0},
		{"will without fields [MQTT-3.1.2-9]", ErrMalformed, connect(5, 0x04), 0},
		{"will topic with a wildcard", ErrMalformed, connect(5, 0x04, []byte{0}, wire.Data("a/#"), wire.Data("")), 0},
		{"user name flag alone [MQTT-3.1.2-17]", ErrMalformed, connect(5, 0x80), 0},
		{"password flag alone [MQTT-3.1.2-19]", ErrMalformed, connect(5, 0x40), 0},
		{"user name without its flag [MQTT-3.1.2-16]", ErrMalformed, connect(5, 0x00, wire.Data("user")), 0},
		{"password without a user name in 3.1.1 [MQTT-3.1.2-22]", ErrMalformed, connect(4, 0x40, wire.Data("p")), 0},
		{
			"client identifier missing [MQTT-3.1.3-3]",
			ErrMalformed,
			wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 2}, wire.U16(0)),
			0,
		},
		{
			"client identifier not UTF-8 [MQTT-3.1.3-4]", ErrMalformed,
			wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 2}, wire.U16(0), wire.Data("\xff")), 0,
		},
	})
}

// TestConnectQuotesTheProtocol proves that the error quotes the name of another protocol, up to 20 characters of it.
func TestConnectQuotesTheProtocol(t *testing.T) {
	t.Parallel()

	name := "a\n" + strings.Repeat("b", 100)
	request := wire.Packet(0x10, wire.Data(name), []byte{4, 2}, wire.U16(0), wire.Data("id"))

	_, err := NewReader(bytes.NewReader(request), 0, 0).Read()
	require.ErrorIs(t, err, ErrVersion)
	require.EqualError(t, err, `reading CONNECT: unsupported protocol version: "a\nbbbbbbbbbbbbbbbbbb" 3.1.1`)
}

// TestConnectRefusedOnWrite proves that a CONNECT packet that breaks a rule is not written.
func TestConnectRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"long client identifier", ErrMalformed, &Connect{Version: V5, ClientID: strings.Repeat("x", 65_536)}, V5},
		{"long password", ErrMalformed, &Connect{Version: V5, Password: make(Secret, 65_536)}, V5},
		{
			"client identifier not UTF-8 [MQTT-3.1.3-4]", ErrMalformed,
			&Connect{Version: V5, ClientID: "\xff"}, V5,
		},
		{
			"will topic not UTF-8 [MQTT-3.1.3-11]", ErrMalformed,
			&Connect{Version: V5, Will: &Will{Topic: "\xff"}}, V5,
		},
		{
			"user name not UTF-8 [MQTT-3.1.3-12]", ErrMalformed,
			&Connect{Version: V5, Username: new("\xff")}, V5,
		},
		{
			"password without a user name in 3.1.1 [MQTT-3.1.2-22]", ErrUnsupported,
			&Connect{Version: V311, CleanStart: true, Password: Secret("p")}, V311,
		},
		{"empty client identifier in 3.1.1 [MQTT-3.1.3-7]", ErrProtocol, &Connect{Version: V311}, V311},
		{
			"will at QoS 3 [MQTT-3.1.2-12]", ErrMalformed,
			&Connect{Version: V5, Will: &Will{Topic: "a", QoS: 3}}, V5,
		},
		{
			"will topic with a wildcard", ErrMalformed,
			&Connect{Version: V5, Will: &Will{Topic: "#"}}, V5,
		},
		{
			"will properties in 3.1.1", ErrUnsupported,
			&Connect{Version: V311, CleanStart: true, Will: &Will{
				Topic: "a", Properties: &Properties{WillDelayInterval: 1},
			}}, V311,
		},
	})
}
