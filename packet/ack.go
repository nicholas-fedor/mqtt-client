// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

// PubAck acknowledges a message at QoS 1.
type PubAck struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// PacketID is the packet identifier of the message.
	PacketID uint16
	// ReasonCode is the result. 3.1.1 has only [Success].
	ReasonCode ReasonCode
}

// PubRec is the first answer to a message at QoS 2.
type PubRec struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// PacketID is the packet identifier of the message.
	PacketID uint16
	// ReasonCode is the result. A failure ends the exchange. 3.1.1 has only [Success].
	ReasonCode ReasonCode
}

// PubRel answers a [PubRec] that reports a success.
type PubRel struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// PacketID is the packet identifier of the message.
	PacketID uint16
	// ReasonCode is [Success] or [PacketIdentifierNotFound]. 3.1.1 has only [Success].
	ReasonCode ReasonCode
}

// PubComp answers a [PubRel] and ends the exchange.
type PubComp struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// PacketID is the packet identifier of the message.
	PacketID uint16
	// ReasonCode is [Success] or [PacketIdentifierNotFound]. 3.1.1 has only [Success].
	ReasonCode ReasonCode
}

// ack is the form that the four packets share.
type ack struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// PacketID is the packet identifier of the message.
	PacketID uint16
	// ReasonCode is the result.
	ReasonCode ReasonCode
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePubAck].
func (p *PubAck) Type() Type {
	return TypePubAck
}

// decode takes the fields that follow the length of the packet.
func (p *PubAck) decode(in *decoder) {
	(*ack)(p).decode(in, TypePubAck)
}

// encode writes the fields that follow the length of the packet.
func (p *PubAck) encode(out *encoder) {
	(*ack)(p).encode(out, TypePubAck)
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePubRec].
func (p *PubRec) Type() Type {
	return TypePubRec
}

// decode takes the fields that follow the length of the packet.
func (p *PubRec) decode(in *decoder) {
	(*ack)(p).decode(in, TypePubRec)
}

// encode writes the fields that follow the length of the packet.
func (p *PubRec) encode(out *encoder) {
	(*ack)(p).encode(out, TypePubRec)
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePubRel].
func (p *PubRel) Type() Type {
	return TypePubRel
}

// decode takes the fields that follow the length of the packet.
func (p *PubRel) decode(in *decoder) {
	(*ack)(p).decode(in, TypePubRel)
}

// encode writes the fields that follow the length of the packet.
func (p *PubRel) encode(out *encoder) {
	(*ack)(p).encode(out, TypePubRel)
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePubComp].
func (p *PubComp) Type() Type {
	return TypePubComp
}

// decode takes the fields that follow the length of the packet.
func (p *PubComp) decode(in *decoder) {
	(*ack)(p).decode(in, TypePubComp)
}

// encode writes the fields that follow the length of the packet.
func (p *PubComp) encode(out *encoder) {
	(*ack)(p).encode(out, TypePubComp)
}

// decode takes the fields that the four packets share.
//
// Parameters:
//   - in: the packet.
//   - kind: the type of the packet.
func (a *ack) decode(in *decoder, kind Type) {
	a.PacketID = in.packetID()
	a.ReasonCode, a.Properties = in.outcome(kind)
	in.finish()
}

// encode writes the fields that the four packets share.
//
// Parameters:
//   - out: the packet.
//   - kind: the type of the packet.
func (a *ack) encode(out *encoder, kind Type) {
	out.packetID(a.PacketID)
	out.outcome(kind, a.ReasonCode, a.Properties)
}
