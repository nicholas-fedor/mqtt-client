// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bytes"
	"encoding/binary"
)

// decoder takes the fields of a packet from its bytes.
//
// The first error stays, and every field after it is the zero value. A caller therefore reads all the
// fields it needs and checks the error once.
type decoder struct {
	// err is the first error, or nil.
	err error
	// data holds the bytes that are left.
	data []byte
	// version is the version of the connection.
	version Version
	// flags holds the low four bits of the first byte of the packet.
	flags byte
}

const (
	// continuation marks a byte of a variable byte integer that another byte follows.
	continuation = 0x80
	// varintBits is the number of value bits in a byte of a variable byte integer.
	varintBits = 7
	// maxVarintBytes is the most bytes of a variable byte integer.
	maxVarintBytes = 4
	// maxVarint is the largest variable byte integer.
	maxVarint = 1<<(varintBits*maxVarintBytes) - 1
	// uint16Bytes is the size of a two byte integer, which is also the length prefix of a string.
	uint16Bytes = 2
	// uint32Bytes is the size of a four byte integer.
	uint32Bytes = 4
)

// binary takes binary data and copies it.
//
// Parameters:
//   - what: what the data is, for an error.
//
// Returns:
//   - []byte: the data. It is nil only after an error.
func (d *decoder) binary(what string) []byte {
	return bytes.Clone(d.take(what, int(d.uint16(what))))
}

// byte takes one byte.
//
// Parameters:
//   - what: what the byte is, for an error.
//
// Returns:
//   - byte: the byte.
func (d *decoder) byte(what string) byte {
	data := d.take(what, 1)
	if d.err != nil {
		return 0
	}

	return data[0]
}

// fail keeps the first error.
//
// Parameters:
//   - err: the error, or nil when there is none.
func (d *decoder) fail(err error) {
	if d.err == nil && err != nil {
		d.err = err
		d.data = nil
	}
}

// finish checks that the packet holds nothing after its last field.
func (d *decoder) finish() {
	if len(d.data) > 0 {
		d.fail(malformedf("%d bytes after the last field", len(d.data)))
	}
}

// outcome takes the reason code and the properties at the end of a packet.
//
// A packet can leave out its properties when it has none, and then also its reason code when that is
// [Success].
//
// Parameters:
//   - kind: the type of the packet.
//
// Returns:
//   - ReasonCode: the reason code.
//   - *Properties: the properties, or nil.
func (d *decoder) outcome(kind Type) (ReasonCode, *Properties) {
	if d.version == V311 || len(d.data) == 0 {
		return Success, nil
	}

	code := d.reasonCode(kind)
	if len(d.data) == 0 {
		return code, nil
	}

	return code, d.properties(kind)
}

// packetID takes a packet identifier, which is never 0.
//
// Returns:
//   - uint16: the packet identifier.
func (d *decoder) packetID() uint16 {
	id := d.uint16("packet identifier")
	if id == 0 {
		d.fail(protocolf("packet identifier is 0"))
	}

	return id
}

// reasonCode takes the reason code of a packet.
//
// It accepts every code that reports a failure, since a refusal stays a refusal when the server gives
// a reason that the specification does not list for the packet.
//
// Parameters:
//   - kind: the type of the packet.
//
// Returns:
//   - ReasonCode: the reason code.
func (d *decoder) reasonCode(kind Type) ReasonCode {
	code := ReasonCode(d.byte("reason code"))
	if !code.IsError() {
		d.fail(code.checkIn(kind, V5))
	}

	return code
}

// reasonCodes takes the reason codes that fill the rest of a packet. There is at least one.
//
// Parameters:
//   - kind: the type of the packet.
//
// Returns:
//   - []ReasonCode: the reason codes.
func (d *decoder) reasonCodes(kind Type) []ReasonCode {
	codes := make([]ReasonCode, 0, len(d.data))
	for len(d.data) > 0 {
		codes = append(codes, d.reasonCode(kind))
	}

	d.fail(checkReasonCodes(kind, len(codes)))

	return codes
}

// string takes a UTF-8 encoded string.
//
// Parameters:
//   - what: what the string is, for an error.
//
// Returns:
//   - string: the string.
func (d *decoder) string(what string) string {
	value := string(d.take(what, int(d.uint16(what))))
	d.fail(validateString(what, value))

	return value
}

// take takes a number of bytes.
//
// Parameters:
//   - what: what the bytes are, for an error.
//   - size: the number of bytes.
//
// Returns:
//   - []byte: the bytes, which share memory with the packet, or nil after an error.
func (d *decoder) take(what string, size int) []byte {
	if d.err != nil {
		return nil
	}

	if size > len(d.data) {
		d.fail(malformedf("packet ends inside the %s", what))

		return nil
	}

	data := d.data[:size:size]

	d.data = d.data[size:]

	return data
}

// topicFilter takes a topic filter.
//
// Returns:
//   - string: the topic filter.
func (d *decoder) topicFilter() string {
	filter := d.string("topic filter")
	d.fail(checkTopicFilter(filter))

	return filter
}

// uint16 takes a two byte integer.
//
// Parameters:
//   - what: what the number is, for an error.
//
// Returns:
//   - uint16: the number.
func (d *decoder) uint16(what string) uint16 {
	data := d.take(what, uint16Bytes)
	if d.err != nil {
		return 0
	}

	return binary.BigEndian.Uint16(data)
}

// uint32 takes a four byte integer.
//
// Parameters:
//   - what: what the number is, for an error.
//
// Returns:
//   - uint32: the number.
func (d *decoder) uint32(what string) uint32 {
	data := d.take(what, uint32Bytes)
	if d.err != nil {
		return 0
	}

	return binary.BigEndian.Uint32(data)
}

// varint takes a variable byte integer.
//
// Parameters:
//   - what: what the number is, for an error.
//
// Returns:
//   - uint32: the number.
func (d *decoder) varint(what string) uint32 {
	var value uint32

	for index := range maxVarintBytes {
		next := d.byte(what)

		value |= uint32(next&^continuation) << (varintBits * index)

		if next&continuation != 0 {
			continue
		}

		if index > 0 && next == 0 {
			d.fail(malformedf("%s takes more bytes than it needs", what))
		}

		return value
	}

	d.fail(malformedf("%s is longer than %d bytes", what, maxVarintBytes))

	return 0
}
