// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import "strconv"

// Type is the type of a packet.
type Type byte

// typeSet is a set of packet types, with a bit for each.
type typeSet uint16

// The packet types.
const (
	// TypeConnect opens a connection.
	TypeConnect Type = 1
	// TypeConnAck answers a CONNECT.
	TypeConnAck Type = 2
	// TypePublish carries a message.
	TypePublish Type = 3
	// TypePubAck acknowledges a message at QoS 1.
	TypePubAck Type = 4
	// TypePubRec is the first answer to a message at QoS 2.
	TypePubRec Type = 5
	// TypePubRel answers a PUBREC.
	TypePubRel Type = 6
	// TypePubComp answers a PUBREL and ends the exchange.
	TypePubComp Type = 7
	// TypeSubscribe asks for subscriptions.
	TypeSubscribe Type = 8
	// TypeSubAck answers a SUBSCRIBE.
	TypeSubAck Type = 9
	// TypeUnsubscribe ends subscriptions.
	TypeUnsubscribe Type = 10
	// TypeUnsubAck answers an UNSUBSCRIBE.
	TypeUnsubAck Type = 11
	// TypePingReq shows that a client is alive.
	TypePingReq Type = 12
	// TypePingResp answers a PINGREQ.
	TypePingResp Type = 13
	// TypeDisconnect is the last packet of a connection.
	TypeDisconnect Type = 14
	// TypeAuth carries a step of an enhanced authentication. Only 5.0 has it.
	TypeAuth Type = 15
)

// willProperties stands for the properties of a will where a packet type is expected.
const willProperties Type = 0

// The sets of packets that share a reason code or a property.
const (
	// inConnAck holds the answer to a CONNECT.
	inConnAck typeSet = 1 << TypeConnAck
	// inPubAcks holds the packets that acknowledge a PUBLISH.
	inPubAcks typeSet = 1<<TypePubAck | 1<<TypePubRec
	// inSubAcks holds the packets that acknowledge a SUBSCRIBE or an UNSUBSCRIBE.
	inSubAcks typeSet = 1<<TypeSubAck | 1<<TypeUnsubAck
	// inEnds holds the packets that can end a connection.
	inEnds typeSet = inConnAck | 1<<TypeDisconnect
	// inOutcomes holds the packets that report the result of an operation.
	inOutcomes typeSet = inPubAcks | 1<<TypePubRel | 1<<TypePubComp | inSubAcks | inEnds | 1<<TypeAuth
	// inMessages holds the places of a message.
	inMessages typeSet = 1<<TypePublish | 1<<willProperties
	// inOpening holds the packets that open a connection.
	inOpening typeSet = 1<<TypeConnect | inConnAck
	// inSession holds the packets that set the lifetime of a session.
	inSession typeSet = inOpening | 1<<TypeDisconnect
	// inAuthentication holds the packets that carry an enhanced authentication.
	inAuthentication typeSet = inOpening | 1<<TypeAuth
	// inAll holds every place that has properties.
	inAll typeSet = inMessages | inOutcomes | 1<<TypeConnect | 1<<TypeSubscribe | 1<<TypeUnsubscribe
)

// typeNames holds the name of each packet type.
var typeNames = [...]string{
	TypeConnect:     "CONNECT",
	TypeConnAck:     "CONNACK",
	TypePublish:     "PUBLISH",
	TypePubAck:      "PUBACK",
	TypePubRec:      "PUBREC",
	TypePubRel:      "PUBREL",
	TypePubComp:     "PUBCOMP",
	TypeSubscribe:   "SUBSCRIBE",
	TypeSubAck:      "SUBACK",
	TypeUnsubscribe: "UNSUBSCRIBE",
	TypeUnsubAck:    "UNSUBACK",
	TypePingReq:     "PINGREQ",
	TypePingResp:    "PINGRESP",
	TypeDisconnect:  "DISCONNECT",
	TypeAuth:        "AUTH",
}

// String returns the name of the type as the specification writes it.
//
// Returns:
//   - string: the name, such as "CONNACK".
func (t Type) String() string {
	if int(t) < len(typeNames) && typeNames[t] != "" {
		return typeNames[t]
	}

	return "packet type " + strconv.Itoa(int(t))
}

// has reports whether a packet type is in the set.
//
// Parameters:
//   - kind: the packet type.
//
// Returns:
//   - bool: true when it is.
func (s typeSet) has(kind Type) bool {
	return s&(1<<kind) != 0
}
