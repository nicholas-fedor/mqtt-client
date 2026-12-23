// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

// Unsubscribe ends subscriptions.
type Unsubscribe struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// Filters holds the topic filters of the subscriptions. There is at least one.
	Filters []string
	// PacketID is the packet identifier that the [UnsubAck] repeats.
	PacketID uint16
}

// UnsubAck answers an [Unsubscribe].
type UnsubAck struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// ReasonCodes holds the result for each topic filter in order. 5.0 has at least one, and 3.1.1 has
	// none.
	ReasonCodes []ReasonCode
	// PacketID is the packet identifier of the [Unsubscribe].
	PacketID uint16
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeUnsubscribe].
func (u *Unsubscribe) Type() Type {
	return TypeUnsubscribe
}

// decode takes the fields that follow the length of the packet.
func (u *Unsubscribe) decode(in *decoder) {
	u.PacketID = in.packetID()
	u.Properties = in.properties(TypeUnsubscribe)

	for len(in.data) > 0 {
		u.Filters = append(u.Filters, in.topicFilter())
	}

	in.fail(checkFilters(len(u.Filters)))
}

// encode writes the fields that follow the length of the packet.
func (u *Unsubscribe) encode(out *encoder) {
	out.fail(checkFilters(len(u.Filters)))
	out.packetID(u.PacketID)
	out.properties(TypeUnsubscribe, u.Properties)

	for _, filter := range u.Filters {
		out.topicFilter(filter)
	}
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeUnsubAck].
func (u *UnsubAck) Type() Type {
	return TypeUnsubAck
}

// decode takes the fields that follow the length of the packet.
func (u *UnsubAck) decode(in *decoder) {
	u.PacketID = in.packetID()
	u.Properties = in.properties(TypeUnsubAck)

	if in.version == V5 {
		u.ReasonCodes = in.reasonCodes(TypeUnsubAck)
	}

	in.finish()
}

// encode writes the fields that follow the length of the packet.
func (u *UnsubAck) encode(out *encoder) {
	out.packetID(u.PacketID)
	out.properties(TypeUnsubAck, u.Properties)

	// In 3.1.1 a reason code that is set is an error.
	if out.version == V5 || len(u.ReasonCodes) > 0 {
		out.reasonCodes(TypeUnsubAck, u.ReasonCodes)
	}
}
