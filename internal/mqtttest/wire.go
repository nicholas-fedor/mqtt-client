// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"encoding/binary"
	"slices"
)

// Data returns binary data or a string after its two byte length.
//
// Parameters:
//   - value: the data.
//
// Returns:
//   - []byte: the bytes of the field.
func Data[T string | []byte](value T) []byte {
	return append(U16(len(value)), value...)
}

// Packet returns a packet.
//
// Parameters:
//   - first: the first byte, which holds the type and the flags.
//   - fields: the fields after the length.
//
// Returns:
//   - []byte: the bytes of the packet.
func Packet(first byte, fields ...[]byte) []byte {
	body := slices.Concat(fields...)

	return slices.Concat([]byte{first}, Varint(len(body)), body)
}

// Pair returns a User Property.
//
// Parameters:
//   - key: the name.
//   - value: the value.
//
// Returns:
//   - []byte: the bytes of the property.
func Pair(key, value string) []byte {
	return slices.Concat([]byte{0x26}, Data(key), Data(value))
}

// Properties returns properties after their length.
//
// Parameters:
//   - properties: the bytes of each property, which start with its identifier.
//
// Returns:
//   - []byte: the bytes of the field.
func Properties(properties ...[]byte) []byte {
	body := slices.Concat(properties...)

	return append(Varint(len(body)), body...)
}

// Property returns a property.
//
// Parameters:
//   - id: the identifier.
//   - value: the bytes of the value.
//
// Returns:
//   - []byte: the bytes of the property.
func Property(id byte, value []byte) []byte {
	return append([]byte{id}, value...)
}

// U16 returns a two byte integer.
//
// Parameters:
//   - value: the number.
//
// Returns:
//   - []byte: the bytes of the field.
func U16(value int) []byte {
	return binary.BigEndian.AppendUint16(nil, uint16(value)) //nolint:gosec // The tests pass numbers that fit.
}

// U32 returns a four byte integer.
//
// Parameters:
//   - value: the number.
//
// Returns:
//   - []byte: the bytes of the field.
func U32(value uint32) []byte {
	return binary.BigEndian.AppendUint32(nil, value)
}

// Varint returns a variable byte integer.
//
// Parameters:
//   - value: the number.
//
// Returns:
//   - []byte: the bytes of the field.
func Varint(value int) []byte {
	const base = 128

	var encoded []byte

	// This is the algorithm of section 1.5.5 of the 5.0 specification.
	for {
		digit := byte(value % base) //nolint:gosec // The remainder is below 128.

		value /= base
		if value == 0 {
			return append(encoded, digit)
		}

		encoded = append(encoded, digit|base)
	}
}
