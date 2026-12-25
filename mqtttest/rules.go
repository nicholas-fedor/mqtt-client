// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"fmt"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// clientCodes holds the reason codes that only a client sends, for the packets that both sides send.
//
//nolint:exhaustive // The other packets have none.
var clientCodes = map[packet.Type][]packet.ReasonCode{
	packet.TypeDisconnect: {packet.DisconnectWithWill},
	packet.TypeAuth:       {packet.ReAuthenticate},
}

// brokerCodes holds the reason codes that only a broker sends, for the packets that both sides send.
//
//nolint:exhaustive // The other packets have none.
var brokerCodes = map[packet.Type][]packet.ReasonCode{
	packet.TypePubAck: {packet.NoMatchingSubscribers},
	packet.TypePubRec: {packet.NoMatchingSubscribers},
	packet.TypeDisconnect: {
		packet.NotAuthorized,
		packet.ServerBusy,
		packet.ServerShuttingDown,
		packet.KeepAliveTimeout,
		packet.SessionTakenOver,
		packet.TopicFilterInvalid,
		packet.RetainNotSupported,
		packet.QoSNotSupported,
		packet.UseAnotherServer,
		packet.ServerMoved,
		packet.SharedSubscriptionsNotSupported,
		packet.ConnectionRateExceeded,
		packet.MaximumConnectTime,
		packet.SubscriptionIdentifiersNotSupported,
		packet.WildcardSubscriptionsNotSupported,
	},
	packet.TypeAuth: {packet.Success},
}

// checkBroker checks the rules that only apply to what a broker sends.
//
// Parameters:
//   - sent: the packet.
//   - version: the version of the connection, or 0 before the CONNECT packet.
//
// Returns:
//   - error: a [packet.ErrProtocol] that says what is wrong, or nil.
func checkBroker(sent packet.Packet, version packet.Version) error {
	if version == 0 {
		return fmt.Errorf("%w: the client has not sent a CONNECT packet", packet.ErrProtocol)
	}

	switch sent := sent.(type) {
	case *packet.Connect, *packet.Subscribe, *packet.Unsubscribe, *packet.PingReq:
		return fmt.Errorf("%w: only a client sends it", packet.ErrProtocol)
	case *packet.Disconnect:
		if version == packet.V311 {
			return fmt.Errorf("%w: only a client sends it in %s", packet.ErrProtocol, version)
		}

		if sent.Properties != nil && sent.Properties.SessionExpiryInterval != nil {
			return fmt.Errorf("%w: only a client sends a Session Expiry Interval in it", packet.ErrProtocol)
		}
	default:
	}

	return checkCode(sent, clientCodes)
}

// checkClient checks the rules that only apply to what a client sends.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - error: a [packet.ErrProtocol] that says what is wrong, or nil.
func checkClient(received packet.Packet) error {
	switch received := received.(type) {
	case *packet.ConnAck, *packet.SubAck, *packet.UnsubAck, *packet.PingResp:
		return fmt.Errorf("%w: only a broker sends %s", packet.ErrProtocol, received.Type())
	case *packet.Publish:
		if received.Properties != nil && len(received.Properties.SubscriptionIdentifiers) > 0 {
			return fmt.Errorf("%w: only a broker sends a Subscription Identifier in PUBLISH", packet.ErrProtocol)
		}
	case *packet.Disconnect:
		if received.Properties != nil && received.Properties.ServerReference != "" {
			return fmt.Errorf("%w: only a broker sends a Server Reference in DISCONNECT", packet.ErrProtocol)
		}
	default:
	}

	return checkCode(received, brokerCodes)
}

// checkCode checks the reason code of a packet that both sides send.
//
// Parameters:
//   - message: the packet.
//   - others: the reason codes that only the other side sends.
//
// Returns:
//   - error: a [packet.ErrProtocol] that names the reason code, or nil.
func checkCode(message packet.Packet, others map[packet.Type][]packet.ReasonCode) error {
	var code packet.ReasonCode

	switch message := message.(type) {
	case *packet.PubAck:
		code = message.ReasonCode
	case *packet.PubRec:
		code = message.ReasonCode
	case *packet.Disconnect:
		code = message.ReasonCode
	case *packet.Auth:
		code = message.ReasonCode
	default:
	}

	if slices.Contains(others[message.Type()], code) {
		return fmt.Errorf("%w: only the other side sends %s in %s", packet.ErrProtocol, code, message.Type())
	}

	return nil
}

// isFinal reports whether a connection ends after a packet of the broker.
//
// Parameters:
//   - sent: the packet.
//
// Returns:
//   - bool: true for a DISCONNECT packet and for a CONNACK packet that refuses the client.
func isFinal(sent packet.Packet) bool {
	switch sent := sent.(type) {
	case *packet.Disconnect:
		return true
	case *packet.ConnAck:
		return sent.ReasonCode.IsError()
	default:
		return false
	}
}

// inspect checks a packet of a client that the reader has accepted.
//
// Parameters:
//   - received: the packet.
//   - version: the version of the client, or 0 before the CONNECT packet. That one is not checked, because a mistake in
//     it needs an answer.
//
// Returns:
//   - error: an error of the packet package that says which rule the packet breaks, or nil.
func inspect(received packet.Packet, version packet.Version) error {
	if version == 0 {
		return nil
	}

	err := checkClient(received)
	if err != nil {
		return err
	}

	// The packet package reads a few mistakes that it does not write, such as a reason code that does not exist.
	_, err = packet.Append(nil, version, received)
	if err != nil {
		return fmt.Errorf("checking a packet: %w", err)
	}

	return nil
}
