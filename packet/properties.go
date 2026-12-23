// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"math"
	"time"
)

// Properties holds the properties of a packet or a will. Only 5.0 has them.
//
// Each packet type has its own set of properties, and [Append] refuses one that does not belong. A
// field at its zero value is a property that is absent. The fields that are pointers are those where
// an absent property means something else than a zero.
type Properties struct {
	// MessageExpiryInterval is the lifetime of the message in seconds. Without it the message does not
	// expire.
	MessageExpiryInterval *uint32
	// SessionExpiryInterval is how long the server keeps the session after the connection, in seconds.
	// The largest value keeps it without end.
	SessionExpiryInterval *uint32
	// ServerKeepAlive replaces the keep alive that the client asked for, in seconds.
	ServerKeepAlive *uint16
	// MaximumQoS is the highest QoS that the server supports, when that is not QoS 2.
	MaximumQoS *QoS
	// RequestProblemInformation says whether the server can send reason strings and user properties
	// with a failure. The default is true.
	RequestProblemInformation *bool
	// RetainAvailable says whether the server retains messages. The default is true.
	RetainAvailable *bool
	// WildcardSubscriptionAvailable says whether the server supports wildcards. The default is true.
	WildcardSubscriptionAvailable *bool
	// SubscriptionIdentifiersAvailable says whether the server supports subscription identifiers. The
	// default is true.
	SubscriptionIdentifiersAvailable *bool
	// SharedSubscriptionAvailable says whether the server supports shared subscriptions. The default is
	// true.
	SharedSubscriptionAvailable *bool
	// ContentType describes the payload, for example as a MIME type.
	ContentType string
	// ResponseTopic is the topic for the response to a request. A received one is not checked for
	// wildcards.
	ResponseTopic string
	// AssignedClientIdentifier is the client identifier that the server chose.
	AssignedClientIdentifier string
	// AuthenticationMethod is the name of the method of an enhanced authentication.
	AuthenticationMethod string
	// ResponseInformation is a basis for response topics.
	ResponseInformation string
	// ServerReference names another server to use.
	ServerReference string
	// ReasonString is a diagnosis for people.
	ReasonString string
	// CorrelationData identifies the request that a response belongs to.
	CorrelationData []byte
	// AuthenticationData is the data of the authentication method. It can hold credentials.
	AuthenticationData Secret
	// SubscriptionIdentifiers holds the identifiers of the subscriptions that a message matched, or the
	// one identifier of a SUBSCRIBE packet.
	SubscriptionIdentifiers []uint32
	// UserProperties holds the user properties in order.
	UserProperties []UserProperty
	// WillDelayInterval is how long the server waits before it publishes the will, in seconds.
	WillDelayInterval uint32
	// MaximumPacketSize is the largest packet that the sender accepts, in bytes.
	MaximumPacketSize uint32
	// ReceiveMaximum is how many unacknowledged messages at QoS 1 and 2 the sender accepts. The default
	// is 65,535.
	ReceiveMaximum uint16
	// TopicAliasMaximum is the highest topic alias that the sender accepts.
	TopicAliasMaximum uint16
	// TopicAlias is a number that stands for the topic name.
	TopicAlias uint16
	// PayloadFormat says whether the payload is text.
	PayloadFormat PayloadFormat
	// RequestResponseInformation asks the server for a [Properties.ResponseInformation].
	RequestResponseInformation bool
}

// UserProperty is a name and a value whose meaning is up to the application.
type UserProperty struct {
	// Key is the name. The same name can appear more than once.
	Key string
	// Value is the value.
	Value string
}

// PayloadFormat is the format of a payload.
type PayloadFormat byte

// The payload formats.
const (
	// FormatUnspecified is a payload of unspecified bytes.
	FormatUnspecified PayloadFormat = 0
	// FormatUTF8 is a payload of UTF-8 encoded text.
	FormatUTF8 PayloadFormat = 1
)

// Seconds converts a time to the whole seconds in which a property holds it.
//
// Parameters:
//   - duration: the time, which is not negative.
//
// Returns:
//   - uint32: the seconds, rounded up. A time that does not fit gives the largest value.
func Seconds(duration time.Duration) uint32 {
	if duration > math.MaxUint32*time.Second {
		return math.MaxUint32
	}

	return uint32((duration + time.Second - 1) / time.Second) //nolint:gosec // It fits after the check.
}

// validate checks the rules that concern more than one property.
//
// Parameters:
//   - kind: the type of the packet, or willProperties.
//
// Returns:
//   - error: an [ErrProtocol] that says what is wrong, or nil.
func (p *Properties) validate(kind Type) error {
	switch {
	case p.AuthenticationData != nil && p.AuthenticationMethod == "":
		return protocolf("Authentication Data without an Authentication Method")
	case kind == TypeSubscribe && len(p.SubscriptionIdentifiers) > 1:
		return protocolf("more than one Subscription Identifier in %s", kind)
	default:
		return nil
	}
}
