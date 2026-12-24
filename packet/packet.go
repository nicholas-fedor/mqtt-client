// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"fmt"
	"sync"
)

// Packet is a packet of MQTT. The types of this package are the only ones.
type Packet interface {
	// Type returns the type of the packet.
	Type() Type
	// decode takes the fields that follow the length of the packet.
	decode(in *decoder)
}

const (
	// typeShift is the position of the packet type in the first byte.
	typeShift = 4
	// flagsMask selects the flags in the first byte.
	flagsMask = 0x0F
	// reservedFlags holds the flags of the packets that a session keeps track of, which the
	// specification reserves with this value.
	reservedFlags = 0x02
)

// blanks returns an empty packet for each packet type.
var blanks = [...]func() Packet{
	TypeConnect:     func() Packet { return new(Connect) },
	TypeConnAck:     func() Packet { return new(ConnAck) },
	TypePublish:     func() Packet { return new(Publish) },
	TypePubAck:      func() Packet { return new(PubAck) },
	TypePubRec:      func() Packet { return new(PubRec) },
	TypePubRel:      func() Packet { return new(PubRel) },
	TypePubComp:     func() Packet { return new(PubComp) },
	TypeSubscribe:   func() Packet { return new(Subscribe) },
	TypeSubAck:      func() Packet { return new(SubAck) },
	TypeUnsubscribe: func() Packet { return new(Unsubscribe) },
	TypeUnsubAck:    func() Packet { return new(UnsubAck) },
	TypePingReq:     func() Packet { return new(PingReq) },
	TypePingResp:    func() Packet { return new(PingResp) },
	TypeDisconnect:  func() Packet { return new(Disconnect) },
	TypeAuth:        func() Packet { return new(Auth) },
}

// encoders holds encoders for the next packets, so that a packet needs no memory for one.
var encoders sync.Pool

// Append writes a packet to the end of a slice.
//
// It refuses a packet that breaks a rule of its version. That includes one that sets something its
// version does not have, which matches [ErrUnsupported].
//
// Parameters:
//   - dst: the slice to append to. It can be nil.
//   - version: the version of the connection. A [Connect] names its own version instead.
//   - packet: the packet.
//
// Returns:
//   - []byte: the extended slice, or dst as it was after an error.
//   - error: an error that says what is wrong with the packet.
func Append(dst []byte, version Version, packet Packet) ([]byte, error) {
	if connect, ok := packet.(*Connect); ok {
		version = connect.Version
	}

	out, ok := encoders.Get().(*encoder)
	if !ok {
		out = new(encoder)
	}

	defer func() {
		// An encoder that waits must not keep the memory of a packet.
		*out = encoder{}
		encoders.Put(out)
	}()

	start := len(dst)

	*out = encoder{err: nil, data: dst, payload: nil, version: version, flags: 0}
	if !version.supported() {
		out.fail(fmt.Errorf("%w: %s", ErrVersion, version))
	}

	kind := out.packet(packet)
	out.prefix(start, len(out.data)-start+len(out.payload), byte(kind)<<typeShift|fixedFlags(kind)|out.flags)

	if out.err != nil {
		return dst, fmt.Errorf("writing %s: %w", kind, out.err)
	}

	return append(out.data, out.payload...), nil
}

// fixedFlags returns the flags that every packet of a type has. Only a PUBLISH packet has others.
//
// Parameters:
//   - kind: the type of the packet.
//
// Returns:
//   - byte: the low four bits of the first byte.
func fixedFlags(kind Type) byte {
	if kind == TypePubRel || kind == TypeSubscribe || kind == TypeUnsubscribe {
		return reservedFlags
	}

	return 0
}
