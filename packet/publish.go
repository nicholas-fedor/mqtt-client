// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

// Publish carries a message. Both sides send it.
type Publish struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// Topic is the topic name. In 5.0 it can be empty when a [Properties.TopicAlias] stands for it.
	Topic string
	// Payload is the content. One that was read shares memory with nothing else.
	Payload []byte
	// PacketID identifies the exchange at QoS 1 and 2. A message at QoS 0 has none.
	PacketID uint16
	// QoS is the Quality of Service.
	QoS QoS
	// Duplicate marks a packet that was sent before.
	Duplicate bool
	// Retain asks the server to retain the message. From the server it marks a retained message.
	Retain bool
}

// The flags in the first byte of a PUBLISH packet.
const (
	// retainFlag stands for [Publish.Retain].
	retainFlag = 1 << 0
	// qosShift is the position of the QoS.
	qosShift = 1
	// duplicateFlag stands for [Publish.Duplicate].
	duplicateFlag = 1 << 3
)

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePublish].
func (p *Publish) Type() Type {
	return TypePublish
}

// decode takes the fields that follow the length of the packet.
func (p *Publish) decode(in *decoder) {
	p.Retain = in.flags&retainFlag != 0
	p.QoS = QoS(in.flags >> qosShift & qosMask)
	p.Duplicate = in.flags&duplicateFlag != 0

	p.Topic = in.string("topic name")
	if p.QoS != AtMostOnce {
		p.PacketID = in.packetID()
	}

	p.Properties = in.properties(TypePublish)

	in.fail(p.validate())

	p.Payload = in.data
}

// encode writes the fields that follow the length of the packet.
func (p *Publish) encode(out *encoder) {
	out.fail(p.validate())

	out.flags = byte(p.QoS) << qosShift
	if p.Retain {
		out.flags |= retainFlag
	}

	if p.Duplicate {
		out.flags |= duplicateFlag
	}

	out.string("topic name", p.Topic)

	if p.QoS != AtMostOnce {
		out.packetID(p.PacketID)
	}

	out.properties(TypePublish, p.Properties)

	out.payload = p.Payload
}

// validate checks the rules that concern the topic and the flags.
//
// Returns:
//   - error: an error that says what is wrong, or nil.
func (p *Publish) validate() error {
	switch {
	case p.QoS > ExactlyOnce:
		return malformedf("message at %s", p.QoS)
	case p.QoS == AtMostOnce && p.Duplicate:
		return malformedf("duplicate at %s", p.QoS)
	case p.Topic != "":
		return checkTopicName(p.Topic)
	case p.Properties == nil || p.Properties.TopicAlias == 0:
		return protocolf("neither a topic name nor a Topic Alias")
	default:
		return nil
	}
}
