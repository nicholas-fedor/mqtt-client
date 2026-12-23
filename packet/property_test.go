// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// places holds the places of properties by the names that the tables of the specification use.
var places = []string{
	"CONNECT", "CONNACK", "PUBLISH", "Will", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBSCRIBE", "SUBACK",
	"UNSUBSCRIBE", "UNSUBACK", "DISCONNECT", "AUTH",
}

// propertyTable is table 2-4 of the 5.0 specification with a value for each property.
var propertyTable = []struct {
	name   string
	value  []byte
	places []string
	id     byte
}{
	{"Payload Format Indicator", []byte{1}, []string{"PUBLISH", "Will"}, 0x01},
	{"Message Expiry Interval", wire.U32(1), []string{"PUBLISH", "Will"}, 0x02},
	{"Content Type", wire.Data("x"), []string{"PUBLISH", "Will"}, 0x03},
	{"Response Topic", wire.Data("x"), []string{"PUBLISH", "Will"}, 0x08},
	{"Correlation Data", wire.Data("x"), []string{"PUBLISH", "Will"}, 0x09},
	{"Subscription Identifier", []byte{1}, []string{"PUBLISH", "SUBSCRIBE"}, 0x0B},
	{"Session Expiry Interval", wire.U32(1), []string{"CONNECT", "CONNACK", "DISCONNECT"}, 0x11},
	{"Assigned Client Identifier", wire.Data("x"), []string{"CONNACK"}, 0x12},
	{"Server Keep Alive", wire.U16(1), []string{"CONNACK"}, 0x13},
	{"Authentication Method", wire.Data("x"), []string{"CONNECT", "CONNACK", "AUTH"}, 0x15},
	{"Authentication Data", wire.Data("x"), []string{"CONNECT", "CONNACK", "AUTH"}, 0x16},
	{"Request Problem Information", []byte{1}, []string{"CONNECT"}, 0x17},
	{"Will Delay Interval", wire.U32(1), []string{"Will"}, 0x18},
	{"Request Response Information", []byte{1}, []string{"CONNECT"}, 0x19},
	{"Response Information", wire.Data("x"), []string{"CONNACK"}, 0x1A},
	{"Server Reference", wire.Data("x"), []string{"CONNACK", "DISCONNECT"}, 0x1C},
	{"Reason String", wire.Data("x"), []string{
		"CONNACK", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBACK", "UNSUBACK", "DISCONNECT", "AUTH",
	}, 0x1F},
	{"Receive Maximum", wire.U16(1), []string{"CONNECT", "CONNACK"}, 0x21},
	{"Topic Alias Maximum", wire.U16(1), []string{"CONNECT", "CONNACK"}, 0x22},
	{"Topic Alias", wire.U16(1), []string{"PUBLISH"}, 0x23},
	{"Maximum QoS", []byte{1}, []string{"CONNACK"}, 0x24},
	{"Retain Available", []byte{1}, []string{"CONNACK"}, 0x25},
	{"User Property", slices.Concat(wire.Data("x"), wire.Data("y")), places, 0x26},
	{"Maximum Packet Size", wire.U32(1), []string{"CONNECT", "CONNACK"}, 0x27},
	{"Wildcard Subscription Available", []byte{1}, []string{"CONNACK"}, 0x28},
	{"Subscription Identifier Available", []byte{1}, []string{"CONNACK"}, 0x29},
	{"Shared Subscription Available", []byte{1}, []string{"CONNACK"}, 0x2A},
}

// withProperties returns a packet that is valid apart from the properties, which it holds as they are.
func withProperties(place string, properties []byte) []byte {
	// An AUTH packet and Authentication Data both need a method.
	if properties[0] == 0x16 || place == "AUTH" && properties[0] != 0x15 {
		properties = slices.Concat(wire.Property(0x15, wire.Data("m")), properties)
	}

	field := wire.Properties(properties)
	id := wire.U16(1)

	switch place {
	case "CONNECT":
		return wire.Packet(0x10, wire.Data("MQTT"), []byte{5, 0}, wire.U16(0), field, wire.Data(""))
	case "Will":
		return wire.Packet(0x10, wire.Data("MQTT"), []byte{5, 4}, wire.U16(0), []byte{0}, wire.Data(""), field,
			wire.Data("w"), wire.Data(""))
	case "CONNACK":
		return wire.Packet(0x20, []byte{0, 0}, field)
	case "PUBLISH":
		return wire.Packet(0x30, wire.Data("a"), field)
	case "SUBSCRIBE":
		return wire.Packet(0x82, id, field, wire.Data("a"), []byte{0})
	case "UNSUBSCRIBE":
		return wire.Packet(0xA2, id, field, wire.Data("a"))
	case "SUBACK":
		return wire.Packet(0x90, id, field, []byte{0})
	case "UNSUBACK":
		return wire.Packet(0xB0, id, field, []byte{0})
	case "DISCONNECT":
		return wire.Packet(0xE0, []byte{0}, field)
	case "AUTH":
		return wire.Packet(0xF0, []byte{0}, field)
	default:
		first := map[string]byte{"PUBACK": 0x40, "PUBREC": 0x50, "PUBREL": 0x62, "PUBCOMP": 0x70}[place]

		return wire.Packet(first, id, []byte{0}, field)
	}
}

// TestPropertyPlaces reads and writes each property in every packet. It is refused where the table of
// the specification does not list it.
func TestPropertyPlaces(t *testing.T) {
	t.Parallel()

	for _, property := range propertyTable {
		for _, place := range places {
			t.Run(property.name+" in "+place, func(t *testing.T) {
				t.Parallel()

				encoded := withProperties(place, wire.Property(property.id, property.value))
				got, err := readOne(encoded, V5)

				if !slices.Contains(property.places, place) {
					require.ErrorIs(t, err, ErrMalformed)

					return
				}

				require.NoError(t, err)

				again, err := Append(nil, V5, got)
				require.NoError(t, err)
				assert.Equal(t, encoded, again)
			})
		}
	}
}

// TestPropertyRepeats proves that only the two properties that can repeat are accepted twice.
func TestPropertyRepeats(t *testing.T) {
	t.Parallel()

	for _, property := range propertyTable {
		value := wire.Property(property.id, property.value)
		_, err := readOne(withProperties(property.places[0], slices.Concat(value, value)), V5)

		if property.name == "User Property" || property.name == "Subscription Identifier" {
			require.NoError(t, err, property.name)
		} else {
			require.ErrorIs(t, err, ErrProtocol, property.name)
		}
	}
}

// TestPropertiesRefusedOnRead proves that properties that break a rule of their form are refused.
func TestPropertiesRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"length above the packet", ErrMalformed, []byte{0xE0, 2, 0, 5}, V5},
		{"length missing [MQTT-2.2.2-1]", ErrMalformed, wire.Packet(0x30, wire.Data("a")), V5},
		{"value missing", ErrMalformed, []byte{0xE0, 3, 0, 1, 0x11}, V5},
		{"identifier 0", ErrMalformed, []byte{0xE0, 4, 0, 2, 0, 0}, V5},
		{"identifier above the last", ErrMalformed, []byte{0xE0, 4, 0, 2, 0x2B, 0}, V5},
		{"identifier in too many bytes", ErrMalformed, []byte{0xE0, 5, 0, 3, 0x9F, 0x00, 0}, V5},
		{
			"user property not UTF-8 [MQTT-1.5.7-1]", ErrMalformed,
			withProperties("DISCONNECT", wire.Pair("k", "\xff")), V5,
		},
	})
}

// TestPropertiesRefusedOnWrite proves that a property is not written into a packet that cannot hold it,
// and that a user property is only written when both of its strings are valid.
func TestPropertiesRefusedOnWrite(t *testing.T) {
	t.Parallel()

	reason := &Properties{ReasonString: "x"}

	testRefusedPackets(t, []refusedPacket{
		{"PUBLISH", ErrProtocol, &Publish{Topic: "a", Properties: reason}, V5},
		{
			"name of a user property not UTF-8 [MQTT-1.5.7-1]", ErrMalformed,
			&Disconnect{Properties: &Properties{UserProperties: []UserProperty{{Key: "\xff", Value: "v"}}}}, V5,
		},
		{
			"value of a user property not UTF-8 [MQTT-1.5.7-1]", ErrMalformed,
			&Disconnect{Properties: &Properties{UserProperties: []UserProperty{{Key: "k", Value: "\xff"}}}}, V5,
		},
		{"UNSUBSCRIBE", ErrProtocol, &Unsubscribe{PacketID: 1, Filters: []string{"a"}, Properties: reason}, V5},
		{"will", ErrProtocol, &Connect{Version: V5, Will: &Will{Topic: "a", Properties: reason}}, V5},
		{
			"will in 3.1.1", ErrUnsupported,
			&Connect{Version: V311, CleanStart: true, Will: &Will{
				Topic: "a", Properties: &Properties{WillDelayInterval: 1},
			}}, V311,
		},
		{"PUBLISH in 3.1.1", ErrUnsupported, &Publish{Topic: "a", Properties: &Properties{ContentType: "x"}}, V311},
	})
}
