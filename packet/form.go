// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"encoding/binary"
	"fmt"
)

// form reads and writes the value of a property.
type form[T any] struct {
	// read takes the value.
	read func(in *decoder, what string) T
	// write writes the value.
	write func(out *encoder, what string, value T)
}

// The forms of the values of properties.
var (
	// flag is a byte that is 0 or 1.
	flag = form[bool]{
		read: func(in *decoder, what string) bool { return readBit(in, what) != 0 },
		write: func(out *encoder, _ string, value bool) {
			if value {
				out.byte(1)
			} else {
				out.byte(0)
			}
		},
	}
	// fourBytes is a four byte integer.
	fourBytes = form[uint32]{
		read:  (*decoder).uint32,
		write: func(out *encoder, _ string, value uint32) { out.uint32(value) },
	}
	// maximumQoS is QoS 0 or 1.
	maximumQoS = form[QoS]{
		read:  func(in *decoder, what string) QoS { return QoS(readBit(in, what)) },
		write: writeBit[QoS],
	}
	// pair is a name and a value.
	pair = form[UserProperty]{
		read: func(in *decoder, what string) UserProperty {
			key := in.string(what)

			return UserProperty{Key: key, Value: in.string(what)}
		},
		write: func(out *encoder, what string, value UserProperty) {
			out.string(what, value.Key)
			out.string(what, value.Value)
		},
	}
	// payloadFormat is a byte that is read as it is, since the publisher and not the server sets it.
	payloadFormat = form[PayloadFormat]{
		read:  func(in *decoder, what string) PayloadFormat { return PayloadFormat(in.byte(what)) },
		write: writeBit[PayloadFormat],
	}
	// responseTopic is a string that is only written when it is a topic name. It is read as it is,
	// since the publisher and not the server sets it.
	responseTopic = form[string]{
		read:  (*decoder).string,
		write: (*encoder).topicName,
	}
	// text is a UTF-8 encoded string.
	text = form[string]{read: (*decoder).string, write: (*encoder).string}
	// twoBytes is a two byte integer.
	twoBytes = form[uint16]{
		read:  (*decoder).uint16,
		write: func(out *encoder, _ string, value uint16) { out.uint16(value) },
	}
	// variableBytes is a variable byte integer.
	variableBytes = form[uint32]{
		read: (*decoder).varint,
		write: func(out *encoder, what string, value uint32) {
			if value > maxVarint {
				out.fail(protocolf("%s is %d", what, value))
			}

			out.data = binary.AppendUvarint(out.data, uint64(value))
		},
	}
)

// readBit takes a byte that is 0 or 1.
//
// Parameters:
//   - in: the packet.
//   - what: what the byte is, for an error.
//
// Returns:
//   - byte: the byte.
func readBit(in *decoder, what string) byte {
	value := in.byte(what)
	if value > 1 {
		in.fail(protocolf("%s is %d", what, value))
	}

	return value
}

// nonzero returns a form that refuses a zero.
//
// Parameters:
//   - as: the form of the number.
//   - reason: the error for a zero.
//
// Returns:
//   - form[Number]: the form.
func nonzero[Number uint16 | uint32](as form[Number], reason error) form[Number] {
	return form[Number]{
		read: func(in *decoder, what string) Number {
			value := as.read(in, what)
			if value == 0 {
				in.fail(fmt.Errorf("%w: %s is 0", reason, what))
			}

			return value
		},
		write: func(out *encoder, what string, value Number) {
			if value == 0 {
				out.fail(fmt.Errorf("%w: %s is 0", reason, what))
			}

			as.write(out, what, value)
		},
	}
}

// writeBit writes a byte that is 0 or 1.
//
// Parameters:
//   - out: the packet.
//   - what: what the byte is, for an error.
//   - value: the byte.
func writeBit[T ~byte](out *encoder, what string, value T) {
	if value > 1 {
		out.fail(protocolf("%s is %d", what, value))
	}

	out.byte(byte(value))
}
