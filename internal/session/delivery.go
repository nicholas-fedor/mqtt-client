// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import "github.com/nicholas-fedor/mqtt-client/packet"

// Delivery is a message from the broker.
type Delivery struct {
	// Publish is the message. Its topic is set even when the broker sent only an alias. It is nil in the
	// entry that takes the place of a message after its PUBREC packet, until the PUBREL packet comes.
	Publish *packet.Publish
	// reason is the reason string for the broker, or empty.
	reason string
	// id is the packet identifier, or 0 at QoS 0.
	id uint16
	// qos is the QoS.
	qos packet.QoS
	// code is the reason code for the broker.
	code packet.ReasonCode
	// acknowledged reports that the application is done with the message.
	acknowledged bool
	// counted reports that the message counts against the limit of the client.
	counted bool
}

// answer returns a PUBACK or PUBREC packet for the message.
//
// Parameters:
//   - code: the reason code.
//   - reason: the reason string, or empty.
//
// Returns:
//   - packet.Packet: the packet.
func (d *Delivery) answer(code packet.ReasonCode, reason string) packet.Packet { //nolint:ireturn // It is one of two.
	var properties *packet.Properties

	if reason != "" {
		properties = new(packet.Properties)

		properties.ReasonString = reason
	}

	if d.qos == packet.AtLeastOnce {
		return &packet.PubAck{Properties: properties, PacketID: d.id, ReasonCode: code}
	}

	return &packet.PubRec{Properties: properties, PacketID: d.id, ReasonCode: code}
}

// received reports whether a PUBREC packet was sent for the message.
//
// Returns:
//   - bool: true when it was. A PUBREL packet follows.
func (d *Delivery) received() bool {
	return d.Publish == nil
}

// repeats reports whether a packet repeats the message.
//
// Parameters:
//   - publish: a packet with the same packet identifier.
//
// Returns:
//   - bool: true when it does. Until the PUBREL packet each packet with the identifier of a received
//     message repeats it. Before that answer, only the duplicate flag tells.
func (d *Delivery) repeats(publish *packet.Publish) bool {
	return d.qos == publish.QoS && (d.received() || publish.Duplicate)
}
