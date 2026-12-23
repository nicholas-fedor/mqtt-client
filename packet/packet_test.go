// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// TestAppendRefuses proves that a packet is not written without a version or above the largest size.
func TestAppendRefuses(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"no version", ErrVersion, &PingReq{}, 0},
		{"CONNECT of 3.1", ErrVersion, &Connect{Version: 3}, V5},
		{"packet above the largest size", ErrTooLarge, &Publish{Topic: "a", Payload: make([]byte, 1<<28)}, V5},
	})
}

// TestSizes writes and reads packets around each step of the remaining length, MQTT-1.5.5-1, and of
// the memory that a reader reserves.
func TestSizes(t *testing.T) {
	t.Parallel()

	for _, size := range []int{127, 128, 16_383, 16_384, 65_536, 65_537, 262_145, 2_097_151, 2_097_152} {
		want := &Publish{Topic: "a", Payload: bytes.Repeat([]byte("x"), size-3)}

		encoded, err := Append(nil, V311, want)
		require.NoError(t, err)
		require.True(t, bytes.HasPrefix(encoded, append([]byte{0x30}, wire.Varint(size)...)))

		got, err := NewReader(bytes.NewReader(encoded), V311, uint32(len(encoded))).Read()
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}
