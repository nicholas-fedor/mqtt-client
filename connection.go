// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"math"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Connection describes an open connection and what the broker allows on it.
//
// On a 3.1.1 connection the broker does not say what it allows. The limits then have the values that
// 5.0 defines for a broker that names none.
type Connection struct {
	// ClientID is the client identifier, which the broker may have chosen.
	ClientID string
	// Reason is a remark of the broker about the connection. It can be empty. It can hold line breaks and control
	// characters.
	Reason string
	// ResponseInformation is a basis for response topics. It is empty unless the client asked for it.
	ResponseInformation string
	// ServerReference names another server to use. It can be empty.
	ServerReference string
	// UserProperties holds the user properties of the broker.
	UserProperties []UserProperty
	// KeepAlive is the keep alive in use, or 0 when it is off.
	KeepAlive time.Duration
	// SessionExpiry is how long the broker keeps the session after the connection. It is [Forever] when 3.1.1
	// keeps the session, because the broker does not say for how long.
	SessionExpiry time.Duration
	// MaximumPacketSize is the largest packet that the broker accepts, in bytes. It is 0 without a
	// limit.
	MaximumPacketSize uint32
	// ReceiveMaximum is how many unacknowledged messages at QoS 1 and 2 the broker accepts. It is 65535 when the
	// broker does not tell a limit, and 3.1.1 never does.
	ReceiveMaximum uint16
	// TopicAliasMaximum is the highest topic alias that the broker accepts.
	TopicAliasMaximum uint16
	// MaximumQoS is the highest QoS at which the broker accepts messages.
	MaximumQoS QoS
	// Version is the version of the connection.
	Version Version
	// SessionPresent reports that the broker resumed an earlier session.
	SessionPresent bool
	// RetainAvailable reports that the broker retains messages.
	RetainAvailable bool
	// WildcardSubscriptions reports that the broker accepts filters with wildcards.
	WildcardSubscriptions bool
	// SubscriptionIdentifiers reports that the broker accepts subscription identifiers.
	SubscriptionIdentifiers bool
	// SharedSubscriptions reports that the broker accepts shared subscriptions.
	SharedSubscriptions bool
}

// newConnection returns the description of a connection that the broker accepted.
//
// Parameters:
//   - connect: the CONNECT packet of the client, with properties.
//   - answer: the CONNACK packet of the broker.
//
// Returns:
//   - Connection: the description.
func newConnection(connect *packet.Connect, answer *packet.ConnAck) Connection {
	properties := cmp.Or(answer.Properties, new(packet.Properties))

	expiry := time.Duration(valueOr(
		properties.SessionExpiryInterval, valueOr(connect.Properties.SessionExpiryInterval, 0),
	)) * time.Second
	if connect.Version == V311 && !connect.CleanStart {
		expiry = Forever
	}

	return Connection{
		ClientID:                cmp.Or(properties.AssignedClientIdentifier, connect.ClientID),
		Reason:                  properties.ReasonString,
		ResponseInformation:     properties.ResponseInformation,
		ServerReference:         properties.ServerReference,
		UserProperties:          properties.UserProperties,
		KeepAlive:               time.Duration(valueOr(properties.ServerKeepAlive, connect.KeepAlive)) * time.Second,
		SessionExpiry:           expiry,
		MaximumPacketSize:       properties.MaximumPacketSize,
		ReceiveMaximum:          cmp.Or(properties.ReceiveMaximum, math.MaxUint16),
		TopicAliasMaximum:       properties.TopicAliasMaximum,
		MaximumQoS:              valueOr(properties.MaximumQoS, ExactlyOnce),
		Version:                 connect.Version,
		SessionPresent:          answer.SessionPresent,
		RetainAvailable:         valueOr(properties.RetainAvailable, true),
		WildcardSubscriptions:   valueOr(properties.WildcardSubscriptionAvailable, true),
		SubscriptionIdentifiers: connect.Version == V5 && valueOr(properties.SubscriptionIdentifiersAvailable, true),
		SharedSubscriptions:     valueOr(properties.SharedSubscriptionAvailable, true),
	}
}

// terms returns what the session has to know about the connection.
//
// Parameters:
//   - connect: the CONNECT packet of the client, with properties.
//   - config: the configuration of the client.
//
// Returns:
//   - session.Terms: the terms.
func (c *Connection) terms(connect *packet.Connect, config *Config) session.Terms {
	return session.Terms{
		ClientID: c.ClientID, MaximumPacketSize: c.MaximumPacketSize,
		SendMaximum:    min(config.sendMaximum(c.Version), c.ReceiveMaximum),
		ReceiveMaximum: connect.Properties.ReceiveMaximum,
		SendAliases:    min(config.OutboundTopicAliases, c.TopicAliasMaximum),
		ReceiveAliases: connect.Properties.TopicAliasMaximum, MaximumQoS: c.MaximumQoS, Version: c.Version,
		Lasting: c.SessionExpiry > 0, Present: c.SessionPresent, Retain: c.RetainAvailable,
		Wildcards: c.WildcardSubscriptions, Identifiers: c.SubscriptionIdentifiers, Shared: c.SharedSubscriptions,
	}
}

// valueOr returns the value of a property, or what its absence stands for.
//
// Parameters:
//   - property: the property, or nil when it is absent.
//   - absent: what the absence stands for.
//
// Returns:
//   - T: the value.
func valueOr[T any](property *T, absent T) T { //nolint:ireturn // T is a plain value.
	if property == nil {
		return absent
	}

	return *property
}
