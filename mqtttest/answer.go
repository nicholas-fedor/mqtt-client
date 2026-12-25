// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"fmt"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Accept sends the usual answer to a packet of the client, if it has one.
//
// The broker accepts the client with a new session, each message, and each subscription at the QoS that it asks for. It
// also finishes the exchange of a message at QoS 2 in both directions. A client with an enhanced authentication gets no
// challenge, and an AUTH packet gets no answer.
//
// Parameters:
//   - received: the packet.
func (c *Conn) Accept(received packet.Packet) {
	switch received := received.(type) {
	case *packet.Connect:
		c.Send(&packet.ConnAck{Properties: c.welcome(received), ReasonCode: packet.Success, SessionPresent: false})
	case *packet.Publish:
		c.acknowledge(received)
	case *packet.PubRec:
		// A failure ends the exchange.
		if !received.ReasonCode.IsError() {
			c.Send(&packet.PubRel{Properties: nil, PacketID: received.PacketID, ReasonCode: packet.Success})
		}
	case *packet.PubRel:
		c.Send(&packet.PubComp{Properties: nil, PacketID: received.PacketID, ReasonCode: packet.Success})
	case *packet.Subscribe:
		codes := grant(received.Subscriptions)
		c.Send(&packet.SubAck{Properties: nil, ReasonCodes: codes, PacketID: received.PacketID})
	case *packet.Unsubscribe:
		codes := c.remove(received.Filters)
		c.Send(&packet.UnsubAck{Properties: nil, ReasonCodes: codes, PacketID: received.PacketID})
	case *packet.PingReq:
		c.Send(&packet.PingResp{})
	default:
	}
}

// acknowledge sends the usual answer to a message, which has none at QoS 0.
//
// Parameters:
//   - message: the PUBLISH packet.
func (c *Conn) acknowledge(message *packet.Publish) {
	switch message.QoS {
	case packet.AtLeastOnce:
		c.Send(&packet.PubAck{Properties: nil, PacketID: message.PacketID, ReasonCode: packet.Success})
	case packet.ExactlyOnce:
		c.Send(&packet.PubRec{Properties: nil, PacketID: message.PacketID, ReasonCode: packet.Success})
	case packet.AtMostOnce:
	default:
	}
}

// remove returns the reason codes for the end of subscriptions.
//
// Parameters:
//   - filters: the topic filters.
//
// Returns:
//   - []packet.ReasonCode: a success for each filter, or nil on 3.1.1, which has no codes for this.
func (c *Conn) remove(filters []string) []packet.ReasonCode {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.version != packet.V5 {
		return nil
	}

	return slices.Repeat([]packet.ReasonCode{packet.Success}, len(filters))
}

// welcome returns the properties of the CONNACK packet that accepts a client.
//
// Parameters:
//   - connect: the CONNECT packet.
//
// Returns:
//   - *packet.Properties: a client identifier for a client without one, and the authentication method of the client. It
//     is nil when there is neither, and on 3.1.1.
func (c *Conn) welcome(connect *packet.Connect) *packet.Properties {
	if connect.Version != packet.V5 {
		return nil
	}

	var id, method string

	if connect.ClientID == "" {
		id = fmt.Sprintf("client-%d", c.number)
	}

	if connect.Properties != nil {
		method = connect.Properties.AuthenticationMethod
	}

	if id == "" && method == "" {
		return nil
	}

	//nolint:exhaustruct_v5 // The other properties are absent.
	return &packet.Properties{AssignedClientIdentifier: id, AuthenticationMethod: method}
}

// grant returns the reason codes for new subscriptions.
//
// Parameters:
//   - subscriptions: the subscriptions.
//
// Returns:
//   - []packet.ReasonCode: the QoS that each one asks for.
func grant(subscriptions []packet.Subscription) []packet.ReasonCode {
	codes := make([]packet.ReasonCode, 0, len(subscriptions))
	for _, subscription := range subscriptions {
		codes = append(codes, packet.ReasonCode(subscription.QoS))
	}

	return codes
}
