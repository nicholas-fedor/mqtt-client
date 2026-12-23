// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"bytes"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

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

// usualHeader is the number of bytes that most PUBLISH packets need besides their payload.
const usualHeader = 128

// check checks the rules that writing a packet does not check.
//
// Returns:
//   - error: a [packet.ErrMalformed] that says what is wrong, or nil.
func (m *Message) check() error {
	switch {
	case m.Expiry < 0:
		return fmt.Errorf("%w: negative expiry", packet.ErrMalformed)
	case m.UTF8 && !utf8.Valid(m.Payload):
		return fmt.Errorf("%w: payload is not UTF-8", packet.ErrMalformed)
	default:
		return nil
	}
}

// detach gives the message memory of its own.
func (m *Message) detach() {
	m.Payload = bytes.Clone(m.Payload)
	m.CorrelationData = bytes.Clone(m.CorrelationData)
	m.UserProperties = slices.Clone(m.UserProperties)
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
		properties.MessageExpiryInterval = new(packet.Seconds(m.Expiry))
	}

	if m.UTF8 {
		properties.PayloadFormat = packet.FormatUTF8
	}

	return properties
}

// publish checks the message and returns its PUBLISH packet. A mistake then does not wait for a connection.
//
// Parameters:
//   - version: the version of the connection, as far as it is known.
//
// Returns:
//   - *packet.Publish: the packet without a packet identifier. It shares memory with the message.
//   - error: an error that says what is wrong, or nil.
func (m *Message) publish(version Version) (*packet.Publish, error) {
	err := m.check()
	if err != nil {
		return nil, fmt.Errorf("message for %s: %w", m.Topic, err)
	}

	publish := &packet.Publish{
		Properties: m.properties(), Topic: m.Topic, Payload: nil, PacketID: 0, QoS: m.QoS, Duplicate: false,
		Retain: m.Retain,
	}

	// The session chooses the packet identifier later, and the payload does not matter for the check.
	if m.QoS != AtMostOnce {
		publish.PacketID = 1
	}

	_, err = packet.Append(make([]byte, 0, usualHeader), version, publish)
	if err != nil {
		return nil, err //nolint:wrapcheck // The error names the packet.
	}

	publish.PacketID = 0
	publish.Payload = m.Payload

	return publish, nil
}

// check checks the rules that writing a packet does not check.
//
// Returns:
//   - error: a [packet.ErrMalformed] that says what is wrong, or nil.
func (w *Will) check() error {
	if w.Delay < 0 {
		return fmt.Errorf("%w: negative delay", packet.ErrMalformed)
	}

	return w.Message.check()
}
