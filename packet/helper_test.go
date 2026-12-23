// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bytes"
	"io"
	"slices"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// exchange is a packet and the bytes that the package writes for it.
type exchange struct {
	name    string
	packet  Packet
	bytes   []byte
	version Version
}

// refusedBytes is a packet that a reader has to refuse. A name in brackets is the requirement that it
// breaks.
type refusedBytes struct {
	name    string
	want    error
	bytes   []byte
	version Version
}

// refusedPacket is a packet that cannot be written. A name in brackets is the requirement that it
// breaks.
type refusedPacket struct {
	name    string
	want    error
	packet  Packet
	version Version
}

// messageProperties returns the properties that a message can have, and their bytes. The extra bytes go
// before the user properties.
func messageProperties(extra ...[]byte) (*Properties, []byte) {
	return &Properties{
		PayloadFormat:         FormatUTF8,
		MessageExpiryInterval: new(uint32(0)),
		ContentType:           "text/plain",
		ResponseTopic:         "replies",
		CorrelationData:       []byte{0, 1},
		UserProperties:        []UserProperty{{Key: "a", Value: "1"}, {Key: "a", Value: "2"}},
	}, slices.Concat(
		[]byte{0x01, 1},
		wire.Property(0x02, wire.U32(0)),
		wire.Property(0x03, wire.Data("text/plain")),
		wire.Property(0x08, wire.Data("replies")),
		wire.Property(0x09, wire.Data([]byte{0, 1})),
		slices.Concat(extra...),
		wire.Pair("a", "1"), wire.Pair("a", "2"),
	)
}

// reasonProperties returns the properties that explain a reason code, and their field.
func reasonProperties() (*Properties, []byte) {
	return &Properties{ReasonString: "no", UserProperties: []UserProperty{{Key: "k", Value: "v"}}},
		wire.Properties(wire.Property(0x1F, wire.Data("no")), wire.Pair("k", "v"))
}

// allExchanges returns the exchanges of every packet type.
func allExchanges() []exchange {
	return slices.Concat(connectExchanges(), connAckExchanges(), publishExchanges(), ackExchanges(),
		subscribeExchanges(), unsubscribeExchanges(), connectionExchanges())
}

// readOne reads one packet. A CONNECT packet names its own version, so its reader gets none.
func readOne(encoded []byte, version Version) (Packet, error) {
	if len(encoded) > 0 && Type(encoded[0]>>typeShift) == TypeConnect {
		version = 0
	}

	return NewReader(bytes.NewReader(encoded), version, 0).Read()
}

// testExchanges writes and reads each packet and compares it with its bytes.
func testExchanges(t *testing.T, tests []exchange) {
	t.Helper()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			encoded, err := Append([]byte("before"), test.version, test.packet)
			require.NoError(t, err)
			assert.Equal(t, append([]byte("before"), test.bytes...), encoded)

			got, err := readOne(test.bytes, test.version)
			require.NoError(t, err)
			assert.Equal(t, test.packet, got)
			assert.Equal(t, Type(test.bytes[0]>>typeShift), got.Type())
		})
	}
}

// testRefusedBytes reads each packet and expects its error, and the same error from then on.
func testRefusedBytes(t *testing.T, tests []refusedBytes) {
	t.Helper()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			reader := NewReader(iotest.OneByteReader(bytes.NewReader(test.bytes)), test.version, 0)

			got, err := reader.Read()
			require.ErrorIs(t, err, test.want)
			require.NotErrorIs(t, err, io.EOF)
			assert.Nil(t, got)

			_, again := reader.Read()
			assert.Equal(t, err, again)
		})
	}
}

// testRefusedPackets writes each packet and expects its error, and a slice that has not grown.
func testRefusedPackets(t *testing.T, tests []refusedPacket) {
	t.Helper()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			before := []byte("before")
			got, err := Append(before, test.version, test.packet)
			require.ErrorIs(t, err, test.want)
			assert.Equal(t, before, got)
		})
	}
}
