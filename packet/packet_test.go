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

// TestAppendRefuses proves that a packet is not written without a version or above the largest size, and that a type from
// outside is refused even when it holds a packet.
func TestAppendRefuses(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"no version", ErrVersion, &PingReq{}, 0},
		{"CONNECT of 3.1", ErrVersion, &Connect{Version: 3}, V5},
		{"another type", ErrMalformed, struct{ *Publish }{&Publish{Topic: "a"}}, V5},
		{"packet above the largest size", ErrTooLarge, &Publish{Topic: "a", Payload: make([]byte, 1<<28)}, V5},
	})
}

// TestAppendAllocations proves that a new packet is written without any memory when the slice has room. The test does not
// run in parallel, because the memory of other tests would count too. It repeats the calls 1000 times, because the race
// detector makes a pool drop some of what it gets.
func TestAppendAllocations(t *testing.T) {
	dst := make([]byte, 0, 16)
	payload := []byte("p")

	assert.Zero(t, testing.AllocsPerRun(1000, func() {
		_, err := Append(dst, V5, &Publish{Topic: "a", Payload: payload})
		require.NoError(t, err)

		_, err = Append(dst, V5, &PubAck{PacketID: 1})
		require.NoError(t, err)
	}))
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
