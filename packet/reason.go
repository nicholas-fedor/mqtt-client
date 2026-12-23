// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"fmt"
	"slices"
)

// ReasonCode is the result of an operation, in the terms of MQTT 5.0.
type ReasonCode byte

// reason describes a reason code.
type reason struct {
	// name is the name that the specification gives the code.
	name string
	// packets holds the packets that can hold the code.
	packets typeSet
}

// The reason codes of MQTT 5.0. A code below 0x80 reports success, and one from 0x80 reports failure.
const (
	// Success reports that the operation is complete.
	Success ReasonCode = 0x00
	// NormalDisconnection ends a connection without the will. It has the value of [Success].
	NormalDisconnection ReasonCode = 0x00
	// GrantedQoS0 accepts a subscription at QoS 0. It has the value of [Success].
	GrantedQoS0 ReasonCode = 0x00
	// GrantedQoS1 accepts a subscription at QoS 1.
	GrantedQoS1 ReasonCode = 0x01
	// GrantedQoS2 accepts a subscription at QoS 2.
	GrantedQoS2 ReasonCode = 0x02
	// DisconnectWithWill ends a connection and asks the server to publish the will.
	DisconnectWithWill ReasonCode = 0x04
	// NoMatchingSubscribers accepts a message that nobody subscribes to.
	NoMatchingSubscribers ReasonCode = 0x10
	// NoSubscriptionExisted answers the end of a subscription that was not there.
	NoSubscriptionExisted ReasonCode = 0x11
	// ContinueAuthentication carries on an enhanced authentication.
	ContinueAuthentication ReasonCode = 0x18
	// ReAuthenticate starts another authentication on an open connection.
	ReAuthenticate ReasonCode = 0x19
	// UnspecifiedError gives no reason.
	UnspecifiedError ReasonCode = 0x80
	// MalformedPacket reports bytes that do not form a packet.
	MalformedPacket ReasonCode = 0x81
	// ProtocolError reports a packet that breaks a rule of the protocol.
	ProtocolError ReasonCode = 0x82
	// ImplementationSpecificError reports a valid packet that this receiver does not accept.
	ImplementationSpecificError ReasonCode = 0x83
	// UnsupportedProtocolVersion refuses the version of MQTT.
	UnsupportedProtocolVersion ReasonCode = 0x84
	// ClientIdentifierNotValid refuses the client identifier.
	ClientIdentifierNotValid ReasonCode = 0x85
	// BadUserNameOrPassword refuses the credentials.
	BadUserNameOrPassword ReasonCode = 0x86
	// NotAuthorized reports that the client may not do this.
	NotAuthorized ReasonCode = 0x87
	// ServerUnavailable reports that the server is not available.
	ServerUnavailable ReasonCode = 0x88
	// ServerBusy asks the client to try again later.
	ServerBusy ReasonCode = 0x89
	// Banned reports that an administrator has banned the client.
	Banned ReasonCode = 0x8A
	// ServerShuttingDown reports that the server is stopping.
	ServerShuttingDown ReasonCode = 0x8B
	// BadAuthenticationMethod refuses the authentication method.
	BadAuthenticationMethod ReasonCode = 0x8C
	// KeepAliveTimeout reports that the client was silent for too long.
	KeepAliveTimeout ReasonCode = 0x8D
	// SessionTakenOver reports another connection with the same client identifier.
	SessionTakenOver ReasonCode = 0x8E
	// TopicFilterInvalid refuses a well-formed topic filter.
	TopicFilterInvalid ReasonCode = 0x8F
	// TopicNameInvalid refuses a well-formed topic name.
	TopicNameInvalid ReasonCode = 0x90
	// PacketIdentifierInUse reports a packet identifier that is still in use.
	PacketIdentifierInUse ReasonCode = 0x91
	// PacketIdentifierNotFound reports a packet identifier that is not known.
	PacketIdentifierNotFound ReasonCode = 0x92
	// ReceiveMaximumExceeded reports too many unacknowledged messages.
	ReceiveMaximumExceeded ReasonCode = 0x93
	// TopicAliasInvalid reports a topic alias of 0 or above the maximum.
	TopicAliasInvalid ReasonCode = 0x94
	// PacketTooLarge reports a packet above the size limit.
	PacketTooLarge ReasonCode = 0x95
	// MessageRateTooHigh reports that messages arrive too fast.
	MessageRateTooHigh ReasonCode = 0x96
	// QuotaExceeded reports that a limit was exceeded.
	QuotaExceeded ReasonCode = 0x97
	// AdministrativeAction reports that an administrator closed the connection.
	AdministrativeAction ReasonCode = 0x98
	// PayloadFormatInvalid reports a payload that is not of the format it claims.
	PayloadFormatInvalid ReasonCode = 0x99
	// RetainNotSupported reports that the server does not retain messages.
	RetainNotSupported ReasonCode = 0x9A
	// QoSNotSupported reports a QoS above the maximum of the server.
	QoSNotSupported ReasonCode = 0x9B
	// UseAnotherServer asks the client to use another server for now.
	UseAnotherServer ReasonCode = 0x9C
	// ServerMoved asks the client to use another server from now on.
	ServerMoved ReasonCode = 0x9D
	// SharedSubscriptionsNotSupported reports that the server has no shared subscriptions.
	SharedSubscriptionsNotSupported ReasonCode = 0x9E
	// ConnectionRateExceeded reports that clients connect too often.
	ConnectionRateExceeded ReasonCode = 0x9F
	// MaximumConnectTime reports that the time allowed for the connection is over.
	MaximumConnectTime ReasonCode = 0xA0
	// SubscriptionIdentifiersNotSupported reports that the server has no subscription identifiers.
	SubscriptionIdentifiersNotSupported ReasonCode = 0xA1
	// WildcardSubscriptionsNotSupported reports that the server has no wildcard subscriptions.
	WildcardSubscriptionsNotSupported ReasonCode = 0xA2
)

// failure is the lowest reason code that reports a failure.
const failure ReasonCode = 0x80

// reasons holds the name of each reason code and the packets it can appear in. A code without a name
// does not exist.
var reasons = [256]reason{
	Success:                             {"Success", inOutcomes},
	GrantedQoS1:                         {"Granted QoS 1", 1 << TypeSubAck},
	GrantedQoS2:                         {"Granted QoS 2", 1 << TypeSubAck},
	DisconnectWithWill:                  {"Disconnect with Will Message", 1 << TypeDisconnect},
	NoMatchingSubscribers:               {"No matching subscribers", inPubAcks},
	NoSubscriptionExisted:               {"No subscription existed", 1 << TypeUnsubAck},
	ContinueAuthentication:              {"Continue authentication", 1 << TypeAuth},
	ReAuthenticate:                      {"Re-authenticate", 1 << TypeAuth},
	UnspecifiedError:                    {"Unspecified error", inEnds | inPubAcks | inSubAcks},
	MalformedPacket:                     {"Malformed Packet", inEnds},
	ProtocolError:                       {"Protocol Error", inEnds},
	ImplementationSpecificError:         {"Implementation specific error", inEnds | inPubAcks | inSubAcks},
	UnsupportedProtocolVersion:          {"Unsupported Protocol Version", 1 << TypeConnAck},
	ClientIdentifierNotValid:            {"Client Identifier not valid", 1 << TypeConnAck},
	BadUserNameOrPassword:               {"Bad User Name or Password", 1 << TypeConnAck},
	NotAuthorized:                       {"Not authorized", inEnds | inPubAcks | inSubAcks},
	ServerUnavailable:                   {"Server unavailable", 1 << TypeConnAck},
	ServerBusy:                          {"Server busy", inEnds},
	Banned:                              {"Banned", 1 << TypeConnAck},
	ServerShuttingDown:                  {"Server shutting down", 1 << TypeDisconnect},
	BadAuthenticationMethod:             {"Bad authentication method", inEnds},
	KeepAliveTimeout:                    {"Keep Alive timeout", 1 << TypeDisconnect},
	SessionTakenOver:                    {"Session taken over", 1 << TypeDisconnect},
	TopicFilterInvalid:                  {"Topic Filter invalid", inSubAcks | 1<<TypeDisconnect},
	TopicNameInvalid:                    {"Topic Name invalid", inEnds | inPubAcks},
	PacketIdentifierInUse:               {"Packet Identifier in use", inPubAcks | inSubAcks},
	PacketIdentifierNotFound:            {"Packet Identifier not found", 1<<TypePubRel | 1<<TypePubComp},
	ReceiveMaximumExceeded:              {"Receive Maximum exceeded", 1 << TypeDisconnect},
	TopicAliasInvalid:                   {"Topic Alias invalid", 1 << TypeDisconnect},
	PacketTooLarge:                      {"Packet too large", inEnds},
	MessageRateTooHigh:                  {"Message rate too high", 1 << TypeDisconnect},
	QuotaExceeded:                       {"Quota exceeded", inEnds | inPubAcks | 1<<TypeSubAck},
	AdministrativeAction:                {"Administrative action", 1 << TypeDisconnect},
	PayloadFormatInvalid:                {"Payload format invalid", inEnds | inPubAcks},
	RetainNotSupported:                  {"Retain not supported", inEnds},
	QoSNotSupported:                     {"QoS not supported", inEnds},
	UseAnotherServer:                    {"Use another server", inEnds},
	ServerMoved:                         {"Server moved", inEnds},
	SharedSubscriptionsNotSupported:     {"Shared Subscriptions not supported", 1<<TypeSubAck | 1<<TypeDisconnect},
	ConnectionRateExceeded:              {"Connection rate exceeded", inEnds},
	MaximumConnectTime:                  {"Maximum connect time", 1 << TypeDisconnect},
	SubscriptionIdentifiersNotSupported: {"Subscription Identifiers not supported", 1<<TypeSubAck | 1<<TypeDisconnect},
	WildcardSubscriptionsNotSupported:   {"Wildcard Subscriptions not supported", 1<<TypeSubAck | 1<<TypeDisconnect},
}

// IsError reports whether the code stands for a failure.
//
// Returns:
//   - bool: true from 0x80 upward.
func (c ReasonCode) IsError() bool {
	return c >= failure
}

// String returns the name of the code and its value.
//
// Returns:
//   - string: the name, such as "Not authorized (0x87)".
func (c ReasonCode) String() string {
	name := reasons[c].name
	if name == "" {
		return fmt.Sprintf("reason code 0x%02X", byte(c))
	}

	return fmt.Sprintf("%s (0x%02X)", name, byte(c))
}

// checkIn checks that a packet can hold the code.
//
// Parameters:
//   - kind: the type of the packet.
//   - version: the version of the connection.
//
// Returns:
//   - error: an [ErrProtocol] when the specification does not list the code for the packet, an
//     [ErrUnsupported] when only 5.0 lists it, or nil.
func (c ReasonCode) checkIn(kind Type, version Version) error {
	if !reasons[c].packets.has(kind) {
		return protocolf("%s does not belong in %s", c, kind)
	}

	if version == V311 && !c.isReturnCode(kind) {
		return needsV5(c.String() + " in " + kind.String())
	}

	return nil
}

// checkReasonCodes checks the number of reason codes in a SUBACK or an UNSUBACK packet.
//
// Each reason code answers a topic filter, and a SUBSCRIBE or an UNSUBSCRIBE packet has at least one.
//
// Parameters:
//   - kind: the type of the packet.
//   - count: the number of reason codes.
//
// Returns:
//   - error: an [ErrProtocol] when there is none, or nil.
func checkReasonCodes(kind Type, count int) error {
	if count == 0 {
		return protocolf("no reason code in %s", kind)
	}

	return nil
}

// isReturnCode reports whether a packet of 3.1.1 can express the code.
//
// Parameters:
//   - kind: the type of the packet.
//
// Returns:
//   - bool: true when it can. A packet that has no codes in 3.1.1 stands for a [Success].
func (c ReasonCode) isReturnCode(kind Type) bool {
	switch kind {
	case TypeConnAck:
		return slices.Contains(returnCodes[:], c)
	case TypeSubAck:
		return c <= GrantedQoS2 || c == UnspecifiedError
	case TypeUnsubAck:
		return false
	default:
		return c == Success
	}
}
