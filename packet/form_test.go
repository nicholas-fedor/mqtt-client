// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// TestFormRefusedOnRead proves that a property with a value that it cannot have is refused, and that
// the error names it. That includes a topic alias of 0, MQTT-3.3.2-8.
func TestFormRefusedOnRead(t *testing.T) {
	t.Parallel()

	values := map[byte][]byte{
		0x0B: {0}, 0x17: {2}, 0x19: {2}, 0x21: wire.U16(0), 0x23: wire.U16(0), 0x24: {2}, 0x25: {2}, 0x27: wire.U32(0),
		0x28: {2}, 0x29: {2}, 0x2A: {2},
	}

	for _, property := range propertyTable {
		value, listed := values[property.id]
		if !listed {
			continue
		}

		want := ErrProtocol
		if property.name == "Topic Alias" {
			want = ErrTopicAlias
		}

		_, err := readOne(withProperties(property.places[0], wire.Property(property.id, value)), V5)
		require.ErrorIs(t, err, want, property.name)
		require.ErrorContains(t, err, property.name)
	}
}

// TestFormRefusedOnWrite proves that a value that a property cannot have is not written.
func TestFormRefusedOnWrite(t *testing.T) {
	t.Parallel()

	message := func(properties Properties) *Publish {
		return &Publish{Topic: "a", Properties: &properties}
	}

	testRefusedPackets(t, []refusedPacket{
		{"response topic with a wildcard [MQTT-3.3.2-14]", ErrMalformed, message(Properties{ResponseTopic: "a/+"}), V5},
		{"response topic not UTF-8 [MQTT-3.3.2-13]", ErrMalformed, message(Properties{ResponseTopic: "\xff"}), V5},
		{"content type not UTF-8 [MQTT-3.3.2-19]", ErrMalformed, message(Properties{ContentType: "\xff"}), V5},
		{"payload format 2", ErrProtocol, message(Properties{PayloadFormat: 2}), V5},
		{"subscription identifier 0", ErrProtocol, message(Properties{SubscriptionIdentifiers: []uint32{0}}), V5},
		{
			"subscription identifier above the largest", ErrProtocol,
			message(Properties{SubscriptionIdentifiers: []uint32{1 << 28}}), V5,
		},
		{"maximum QoS 2", ErrProtocol, &ConnAck{Properties: &Properties{MaximumQoS: new(ExactlyOnce)}}, V5},
	})
}

// TestFormTolerance proves that values which a publisher sets are read as they are.
func TestFormTolerance(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		want  Properties
		value []byte
	}{
		{Properties{PayloadFormat: 7}, []byte{0x01, 7}},
		{Properties{ResponseTopic: "a/#"}, wire.Property(0x08, wire.Data("a/#"))},
	} {
		got, err := readOne(withProperties("PUBLISH", test.value), V5)
		require.NoError(t, err)
		assert.Equal(t, &Publish{Topic: "a", Payload: []byte{}, Properties: &test.want}, got)
	}
}
