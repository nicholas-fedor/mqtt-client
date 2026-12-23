// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// acknowledge ends a message at QoS 1.
//
// Parameters:
//   - ack: the PUBACK packet of the broker. One that belongs to no message changes nothing.
//
// Returns:
//   - error: a [packet.ErrProtocol] when the message has another QoS, or nil.
func (o *outbox) acknowledge(ack *packet.PubAck) error {
	message := o.messages[ack.PacketID]
	if message == nil {
		return nil
	}

	if message.publish.QoS != packet.AtLeastOnce {
		return unexpected(ack.Type(), ack.PacketID)
	}

	o.answered(message, ack.Type(), Outcome{Err: nil, Properties: ack.Properties, Code: ack.ReasonCode})

	return nil
}

// answered ends a message with the answer of the broker.
//
// Parameters:
//   - message: the message.
//   - kind: the type of the answer.
//   - outcome: what the answer holds.
func (o *outbox) answered(message *Message, kind packet.Type, outcome Outcome) {
	if outcome.Code.IsError() {
		outcome.Err = o.hooks.Refusal(kind, outcome.Code, message.publish.Topic, outcome.Properties)
	}

	o.forget(message)
	o.finish(message, outcome)
}

// complete ends a message at QoS 2.
//
// Parameters:
//   - comp: the PUBCOMP packet of the broker. One that belongs to no message changes nothing.
//
// Returns:
//   - error: a [packet.ErrProtocol] when the broker has not received the message yet, or nil.
func (o *outbox) complete(comp *packet.PubComp) error {
	message := o.messages[comp.PacketID]
	if message == nil {
		return nil
	}

	if message.stage != stageReleased {
		return unexpected(comp.Type(), comp.PacketID)
	}

	// A broker that does not know the packet identifier has completed the exchange before, and its first
	// answer was lost. The code of the PUBREC packet is the outcome.
	o.answered(message, comp.Type(), message.outcome)

	return nil
}

// receive notes that the broker has a message at QoS 2, and answers with a PUBREL packet.
//
// Parameters:
//   - rec: the PUBREC packet of the broker.
//
// Returns:
//   - error: a [packet.ErrProtocol] when the answer does not fit the message, or nil.
func (o *outbox) receive(rec *packet.PubRec) error {
	message := o.messages[rec.PacketID]
	if message == nil {
		o.receiveUnknown(rec)

		return nil
	}

	switch {
	case message.publish.QoS != packet.ExactlyOnce:
		return unexpected(rec.Type(), rec.PacketID)
	case rec.ReasonCode.IsError() && message.stage == stageReleased:
		return unexpected(rec.Type(), rec.PacketID)
	case rec.ReasonCode.IsError():
		o.answered(message, rec.Type(), Outcome{Err: nil, Properties: rec.Properties, Code: rec.ReasonCode})
	default:
		o.release(message, Outcome{Err: nil, Properties: rec.Properties, Code: rec.ReasonCode})
		o.link.answer(message.pubRel())
	}

	return nil
}

// receiveUnknown answers a PUBREC packet that belongs to no message, so that the broker ends the exchange.
//
// Parameters:
//   - rec: the packet. A refusal has ended the exchange already.
func (o *outbox) receiveUnknown(rec *packet.PubRec) {
	// After the session is closed, a record is left for a later client that goes on with the exchange.
	if rec.ReasonCode.IsError() || o.link.holds(messageKey(rec.PacketID)) {
		return
	}

	o.link.answer(&packet.PubRel{
		Properties: nil, PacketID: rec.PacketID, ReasonCode: o.link.terms.code(packet.PacketIdentifierNotFound),
	})
}

// release notes that a PUBREL packet follows for a message at QoS 2.
//
// Parameters:
//   - message: the message. One that is released already does not change.
//   - outcome: what the PUBREC packet of the broker holds.
func (o *outbox) release(message *Message, outcome Outcome) {
	if message.stage == stageReleased {
		return
	}

	// The PUBREL packets are sent again in the order of the PUBREC packets.
	o.order++

	message.order = o.order
	message.stage = stageReleased
	message.outcome = outcome
	message.publish = &packet.Publish{
		Properties: nil, Topic: message.publish.Topic, Payload: nil, PacketID: 0, QoS: packet.ExactlyOnce,
		Duplicate: false, Retain: false,
	}

	_ = o.save(message, stageReleased) //nolint:errcheck // Only the topic is left, which is valid.
}

// pubRel returns the PUBREL packet of a message.
//
// Returns:
//   - *packet.PubRel: the packet.
func (m *Message) pubRel() *packet.PubRel {
	return &packet.PubRel{Properties: nil, PacketID: m.id, ReasonCode: packet.Success}
}

// unexpected returns the error for an answer that does not fit the exchange of its packet identifier.
//
// Parameters:
//   - kind: the type of the packet.
//   - id: the packet identifier.
//
// Returns:
//   - error: a [packet.ErrProtocol].
func unexpected(kind packet.Type, id uint16) error {
	return fmt.Errorf("%w: unexpected %s for the packet identifier %d", packet.ErrProtocol, kind, id)
}
