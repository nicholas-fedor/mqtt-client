// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bytes"
	"io"
	"runtime"
	"slices"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// TestReadRefusesTheHeader proves that a packet is refused when its first byte or its length breaks a
// rule, or when its type is not expected.
func TestReadRefusesTheHeader(t *testing.T) {
	t.Parallel()

	connect := wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 2}, wire.U16(0), wire.Data(""))

	testRefusedBytes(t, []refusedBytes{
		{"packet type 0", ErrMalformed, []byte{0x00, 0}, V5},
		{"CONNACK with flags [MQTT-2.1.3-1]", ErrMalformed, []byte{0x21, 2, 0, 0}, V311},
		{"PUBREL without its flags [MQTT-3.6.1-1]", ErrMalformed, []byte{0x60, 2, 0, 1}, V5},
		{
			"SUBSCRIBE without its flags [MQTT-3.8.1-1]", ErrMalformed,
			wire.Packet(0x80, wire.U16(1), wire.Data("a"), []byte{0}), V311,
		},
		{
			"UNSUBSCRIBE without its flags [MQTT-3.10.1-1]", ErrMalformed,
			wire.Packet(0xA0, wire.U16(1), wire.Data("a")), V311,
		},
		{"DISCONNECT with flags [MQTT-3.14.1-1]", ErrMalformed, []byte{0xE1, 0}, V5},
		{"AUTH with flags [MQTT-3.15.1-1]", ErrMalformed, []byte{0xF2, 0}, V5},
		{"length in too many bytes [MQTT-1.5.5-1]", ErrMalformed, []byte{0xD0, 0x80, 0x00}, V5},
		{"length of five bytes", ErrMalformed, []byte{0xD0, 0xFF, 0xFF, 0xFF, 0xFF, 0x01}, V5},
		{"first packet other than CONNECT [MQTT-3.1.0-1]", ErrProtocol, []byte{0xC0, 0}, 0},
		{"CONNECT on an open connection [MQTT-3.1.0-2]", ErrProtocol, connect, V311},
		{"unknown version", ErrVersion, []byte{0xC0, 0}, 3},
	})
}

// TestReadReportsAConnectionThatEndsInsideAPacket cuts a packet at every place.
func TestReadReportsAConnectionThatEndsInsideAPacket(t *testing.T) {
	t.Parallel()

	whole := wire.Packet(0x32, wire.Data("a/b"), wire.U16(1), make([]byte, 200))

	for size := 1; size < len(whole); size++ {
		_, err := readOne(whole[:size], V311)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "%+v", size)
	}
}

// TestReadReportsTheErrorOfTheConnection fails the connection at every place of a packet.
func TestReadReportsTheErrorOfTheConnection(t *testing.T) {
	t.Parallel()

	whole := wire.Packet(0x32, wire.Data("a/b"), wire.U16(1), []byte("payload"))

	for size := range whole {
		source := io.MultiReader(bytes.NewReader(whole[:size]), iotest.ErrReader(assert.AnError))

		_, err := NewReader(source, V311, 0).Read()
		require.ErrorIs(t, err, assert.AnError, "%+v", size)
	}
}

// TestReadEnforcesTheLimit proves that the limit counts the whole packet.
func TestReadEnforcesTheLimit(t *testing.T) {
	t.Parallel()

	for _, size := range []int{100, 200} {
		encoded := wire.Packet(0x30, wire.Data("a"), make([]byte, size))

		_, err := NewReader(bytes.NewReader(encoded), V311, uint32(len(encoded))).Read()
		require.NoError(t, err)

		_, err = NewReader(bytes.NewReader(encoded), V311, 1<<32-1).Read()
		require.NoError(t, err)

		_, err = NewReader(bytes.NewReader(encoded), V311, uint32(len(encoded)-1)).Read()
		require.ErrorIs(t, err, ErrTooLarge)
	}
}

// TestReadDoesNotTrustTheLength proves that a length of 256 MB does not reserve 256 MB.
func TestReadDoesNotTrustTheLength(t *testing.T) {
	encoded := []byte{0x30, 0xFF, 0xFF, 0xFF, 0x7F, 0, 1, 'a'}

	var before, after runtime.MemStats

	runtime.ReadMemStats(&before)

	_, err := readOne(encoded, V311)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	runtime.ReadMemStats(&after)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

// TestReadAdoptsTheVersionOfTheConnect reads what a client sends to a server.
func TestReadAdoptsTheVersionOfTheConnect(t *testing.T) {
	t.Parallel()

	stream := slices.Concat(
		wire.Packet(0x10, wire.Data("MQTT"), []byte{5, 2}, wire.U16(0), []byte{0}, wire.Data("")),
		wire.Packet(0x30, wire.Data("a"), wire.Properties(wire.Property(0x03, wire.Data("text"))), []byte("x")),
		[]byte{0xE0, 0},
	)
	reader := NewReader(bytes.NewReader(stream), 0, 0)

	want := []Packet{
		&Connect{Version: V5, CleanStart: true},
		&Publish{Topic: "a", Payload: []byte("x"), Properties: &Properties{ContentType: "text"}},
		&Disconnect{},
	}

	for _, expected := range want {
		got, err := reader.Read()
		require.NoError(t, err)
		assert.Equal(t, expected, got)
	}

	_, err := reader.Read()
	assert.Equal(t, io.EOF, err)
}

// TestReadSharesNoMemoryBetweenPackets proves that a packet stays as it is when the next one arrives.
func TestReadSharesNoMemoryBetweenPackets(t *testing.T) {
	t.Parallel()

	stream := slices.Concat(
		wire.Packet(0x30, wire.Data("a"), []byte("first")), wire.Packet(0x30, wire.Data("b"), []byte("other")),
	)
	reader := NewReader(bytes.NewReader(stream), V311, 0)

	first, err := reader.Read()
	require.NoError(t, err)
	_, err = reader.Read()
	require.NoError(t, err)

	assert.Equal(t, &Publish{Topic: "a", Payload: []byte("first")}, first)
	assert.Empty(t, reader.fields.data)
}
