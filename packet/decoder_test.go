// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// TestVarint reads the smallest and the largest number of each length, and what is no number,
// MQTT-1.5.5-1.
func TestVarint(t *testing.T) {
	t.Parallel()

	for _, value := range []int{0, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, maxVarint} {
		in := decoder{data: append(wire.Varint(value), 9)}
		assert.Equal(t, uint32(value), in.varint("number"))
		require.NoError(t, in.err)
		assert.Equal(t, []byte{9}, in.data)
	}

	for _, encoded := range [][]byte{{}, {0x80}, {0x80, 0x00}, {0xFF, 0x80, 0x00}, {0xFF, 0xFF, 0xFF, 0xFF, 0x01}} {
		in := decoder{data: encoded}
		_ = in.varint("number")
		require.ErrorIs(t, in.err, ErrMalformed, "%+v", encoded)
	}
}

// TestDecoderKeepsTheFirstError proves that every field after an error is empty.
func TestDecoderKeepsTheFirstError(t *testing.T) {
	t.Parallel()

	in := decoder{data: []byte{0, 5, 'a'}, version: V5}

	assert.Empty(t, in.string("first field"))
	assert.Zero(t, in.byte("second field"))
	assert.Zero(t, in.uint16("second field"))
	assert.Zero(t, in.uint32("second field"))
	assert.Nil(t, in.binary("second field"))
	in.finish()

	require.ErrorIs(t, in.err, ErrMalformed)
	require.EqualError(t, in.err, "malformed packet: packet ends inside the first field")
}

// TestReadAcceptsTheLongForms proves that a packet can spell out what it could leave out.
func TestReadAcceptsTheLongForms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  Packet
		bytes []byte
	}{
		{"PUBACK with a success", &PubAck{PacketID: 1}, []byte{0x40, 3, 0, 1, 0}},
		{"PUBACK without properties", &PubAck{PacketID: 1}, []byte{0x40, 4, 0, 1, 0, 0}},
		{"DISCONNECT with a success", &Disconnect{}, []byte{0xE0, 1, 0}},
		{"DISCONNECT without properties", &Disconnect{}, []byte{0xE0, 2, 0, 0}},
		{"AUTH without anything", &Auth{}, []byte{0xF0, 0}},
		{"CONNACK with a default", &ConnAck{Properties: &Properties{}}, []byte{0x20, 6, 0, 0, 3, 0x22, 0, 0}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := readOne(test.bytes, V5)
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}
