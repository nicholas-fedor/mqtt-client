// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
)

// encoder writes the fields of a packet.
//
// The first error stays. A caller therefore writes all the fields and checks the error once.
type encoder struct {
	// err is the first error, or nil.
	err error
	// data holds the bytes written so far.
	data []byte
	// payload goes after data. It is separate so that it is copied once.
	payload []byte
	// version is the version of the connection.
	version Version
	// flags holds the low four bits of the first byte of the packet.
	flags byte
}

// binary writes binary data after its length.
//
// Parameters:
//   - what: what the data is, for an error.
//   - data: the data.
func (e *encoder) binary(what string, data []byte) {
	e.length(what, len(data))

	e.data = append(e.data, data...)
}

// byte writes one byte.
//
// Parameters:
//   - value: the byte.
func (e *encoder) byte(value byte) {
	e.data = append(e.data, value)
}

// fail keeps the first error.
//
// Parameters:
//   - err: the error, or nil when there is none.
func (e *encoder) fail(err error) {
	if e.err == nil {
		e.err = err
	}
}

// length writes the length of a string or of binary data.
//
// Parameters:
//   - what: what the bytes are, for an error.
//   - size: the number of bytes.
func (e *encoder) length(what string, size int) {
	if size > math.MaxUint16 {
		e.fail(malformedf("%s is longer than %d bytes", what, math.MaxUint16))
	}

	e.uint16(uint16(size)) //nolint:gosec // A size that does not fit has failed above.
}

// outcome writes the reason code and the properties at the end of a packet.
//
// It leaves out the properties when there are none, and then also a [Success].
//
// Parameters:
//   - kind: the type of the packet.
//   - code: the reason code.
//   - properties: the properties, or nil.
func (e *encoder) outcome(kind Type, code ReasonCode, properties *Properties) {
	if e.version == V311 {
		e.fail(code.checkIn(kind, V311))
		e.properties(kind, properties)

		return
	}

	start := len(e.data)
	e.reasonCode(kind, code)

	coded := len(e.data)
	e.properties(kind, properties)

	// Without properties, their length is the one byte that follows the reason code.
	switch {
	case len(e.data) > coded+1:
	case code == Success:
		e.data = e.data[:start]
	default:
		e.data = e.data[:coded]
	}
}

// packet writes the fields that follow the length of a packet.
//
// A call through the interface would move every packet to the heap. The calls here do not.
//
// Parameters:
//   - packet: the packet.
//
// Returns:
//   - Type: the type of the packet, or 0 when it is not a type of this package.
func (e *encoder) packet(packet Packet) Type { //nolint:cyclop,funlen // It has a case for each type.
	switch packet := packet.(type) {
	case *Connect:
		packet.encode(e)

		return packet.Type()
	case *ConnAck:
		packet.encode(e)

		return packet.Type()
	case *Publish:
		packet.encode(e)

		return packet.Type()
	case *PubAck:
		packet.encode(e)

		return packet.Type()
	case *PubRec:
		packet.encode(e)

		return packet.Type()
	case *PubRel:
		packet.encode(e)

		return packet.Type()
	case *PubComp:
		packet.encode(e)

		return packet.Type()
	case *Subscribe:
		packet.encode(e)

		return packet.Type()
	case *SubAck:
		packet.encode(e)

		return packet.Type()
	case *Unsubscribe:
		packet.encode(e)

		return packet.Type()
	case *UnsubAck:
		packet.encode(e)

		return packet.Type()
	case *PingReq:
		packet.encode(e)

		return packet.Type()
	case *PingResp:
		packet.encode(e)

		return packet.Type()
	case *Disconnect:
		packet.encode(e)

		return packet.Type()
	case *Auth:
		packet.encode(e)

		return packet.Type()
	default:
		e.fail(malformedf("not a packet of this package"))

		return 0
	}
}

// packetID writes a packet identifier, which is never 0.
//
// Parameters:
//   - id: the packet identifier.
func (e *encoder) packetID(id uint16) {
	if id == 0 {
		e.fail(protocolf("packet identifier is 0"))
	}

	e.uint16(id)
}

// prefix inserts bytes and the number of bytes that follow them.
//
// Parameters:
//   - start: where to insert.
//   - size: the number of bytes that follow.
//   - head: the bytes to insert before the number.
func (e *encoder) prefix(start, size int, head ...byte) {
	if size > maxVarint {
		e.fail(ErrTooLarge)

		return
	}

	inserted := append(make([]byte, 0, len(head)+maxVarintBytes), head...)

	inserted = binary.AppendUvarint(inserted, uint64(size)) //nolint:gosec // A size is not negative.
	e.data = slices.Insert(e.data, start, inserted...)
}

// reasonCode writes a reason code.
//
// Parameters:
//   - kind: the type of the packet.
//   - code: the reason code, which has to be one that the packet can hold.
func (e *encoder) reasonCode(kind Type, code ReasonCode) {
	e.fail(code.checkIn(kind, e.version))
	e.byte(byte(code))
}

// reasonCodes writes the reason codes that fill the rest of a packet. There is at least one.
//
// Parameters:
//   - kind: the type of the packet.
//   - codes: the reason codes.
func (e *encoder) reasonCodes(kind Type, codes []ReasonCode) {
	e.fail(checkReasonCodes(kind, len(codes)))

	for _, code := range codes {
		e.reasonCode(kind, code)
	}
}

// string writes a UTF-8 encoded string.
//
// Parameters:
//   - what: what the string is, for an error.
//   - value: the string.
func (e *encoder) string(what, value string) {
	e.fail(validateString(what, value))
	e.length(what, len(value))

	e.data = append(e.data, value...)
}

// topicFilter writes a topic filter.
//
// Parameters:
//   - filter: the topic filter.
func (e *encoder) topicFilter(filter string) {
	e.string("topic filter", filter)
	e.fail(checkTopicFilter(filter))
}

// topicName writes a string that has to be a topic name.
//
// Parameters:
//   - what: what the topic is, for an error.
//   - name: the topic name.
func (e *encoder) topicName(what, name string) {
	e.string(what, name)

	err := checkTopicName(name)
	if err != nil {
		e.fail(fmt.Errorf("%s: %w", what, err))
	}
}

// uint16 writes a two byte integer.
//
// Parameters:
//   - value: the number.
func (e *encoder) uint16(value uint16) {
	e.data = binary.BigEndian.AppendUint16(e.data, value)
}

// uint32 writes a four byte integer.
//
// Parameters:
//   - value: the number.
func (e *encoder) uint32(value uint32) {
	e.data = binary.BigEndian.AppendUint32(e.data, value)
}
