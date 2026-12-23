// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"bytes"
	"math"
	"slices"
	"time"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Message is an application message.
//
// 3.1.1 has only the topic, the payload, the QoS and the retain flag. A message that sets another field
// fails there with [ErrUnsupported].
type Message struct {
	// Topic is the topic name. It has no wildcards.
	Topic string
	// ContentType describes the payload, for example as a MIME type.
	ContentType string
	// ResponseTopic is the topic for the response to a request. The one of a received message can hold
	// anything, so check it before you publish to it.
	ResponseTopic string
	// Payload is the content.
	Payload []byte
	// CorrelationData identifies the request that a response belongs to.
	CorrelationData []byte
	// UserProperties holds the user properties in order.
	UserProperties []UserProperty
	// Expiry is the lifetime of the message, or 0 when it does not expire. It is sent in whole seconds,
	// rounded up.
	Expiry time.Duration
	// QoS is the Quality of Service.
	QoS QoS
	// Retain asks the broker to keep the message for future subscribers. In a received message it marks
	// one that the broker had kept.
	Retain bool
	// UTF8 marks the payload as UTF-8 encoded text.
	UTF8 bool
}

// Will is the message that the broker publishes when the connection ends without [Client.Disconnect].
type Will struct {
	Message

	// Delay is how long the broker waits before it publishes the will. A client that reconnects in time
	// prevents it. It is sent in whole seconds, rounded up. Only 5.0 has it.
	Delay time.Duration
}

// clone returns a copy that shares no memory with the message.
func (m *Message) clone() *Message {
	message := *m

	message.Payload = bytes.Clone(m.Payload)
	message.CorrelationData = bytes.Clone(m.CorrelationData)
	message.UserProperties = slices.Clone(m.UserProperties)

	return &message
}

// properties returns the properties of the message.
//
// Returns:
//   - *packet.Properties: the properties, or nil when the message has none.
func (m *Message) properties() *packet.Properties {
	plain := m.ContentType == "" && m.ResponseTopic == "" && m.CorrelationData == nil
	if plain && len(m.UserProperties) == 0 && m.Expiry == 0 && !m.UTF8 {
		return nil
	}

	properties := new(packet.Properties)

	properties.ContentType = m.ContentType
	properties.ResponseTopic = m.ResponseTopic
	properties.CorrelationData = m.CorrelationData
	properties.UserProperties = m.UserProperties

	if m.Expiry > 0 {
		properties.MessageExpiryInterval = new(seconds(m.Expiry))
	}

	if m.UTF8 {
		properties.PayloadFormat = packet.FormatUTF8
	}

	return properties
}

// seconds converts a time to the whole seconds of the protocol.
//
// Parameters:
//   - duration: the time, which is not negative.
//
// Returns:
//   - uint32: the seconds, rounded up. A time that does not fit gives the largest value.
func seconds(duration time.Duration) uint32 {
	if duration > math.MaxUint32*time.Second {
		return math.MaxUint32
	}

	return uint32((duration + time.Second - 1) / time.Second) //nolint:gosec // It fits after the check.
}
