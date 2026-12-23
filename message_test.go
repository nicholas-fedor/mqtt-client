// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestMessageDetach proves that a copy of a message then shares no memory with it.
func TestMessageDetach(t *testing.T) {
	t.Parallel()

	message := Message{
		Topic: "t", Payload: []byte("p"), CorrelationData: []byte("c"), UserProperties: []UserProperty{{Key: "k", Value: "v"}},
	}
	clone := message
	clone.detach()
	assert.Equal(t, message, clone)

	message.Payload[0], message.CorrelationData[0], message.UserProperties[0].Key = 'x', 'x', "x"

	assert.Equal(t, "p", string(clone.Payload))
	assert.Equal(t, "c", string(clone.CorrelationData))
	assert.Equal(t, "k", clone.UserProperties[0].Key)
}

// TestMessagePublish proves which messages are refused before they wait for a connection.
func TestMessagePublish(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    error
		name    string
		message Message
		version Version
	}{
		{nil, "plain", Message{Topic: "t", Payload: []byte{0xFF}}, V5},
		{nil, "plain in 3.1.1", Message{Topic: "t", QoS: ExactlyOnce, Retain: true}, V311},
		{nil, "text", Message{Topic: "t", Payload: []byte("ä"), UTF8: true, QoS: AtLeastOnce}, V5},
		{packet.ErrProtocol, "no topic", Message{}, V5},
		{packet.ErrMalformed, "wildcard", Message{Topic: "a/#"}, V5},
		{packet.ErrMalformed, "unknown QoS", Message{Topic: "t", QoS: 3}, V5},
		{packet.ErrMalformed, "negative expiry", Message{Topic: "t", Expiry: -1}, V5},
		{packet.ErrMalformed, "payload that is not UTF-8", Message{Topic: "t", Payload: []byte{0xFF}, UTF8: true}, V5},
		{packet.ErrMalformed, "response topic with a wildcard", Message{Topic: "t", ResponseTopic: "+"}, V5},
		{ErrUnsupported, "expiry in 3.1.1", Message{Topic: "t", Expiry: 1}, V311},
		{ErrUnsupported, "text in 3.1.1", Message{Topic: "t", UTF8: true}, V311},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			config := Config{Version: test.version}
			publish, err := test.message.publish(config.check)
			require.ErrorIs(t, err, test.want)

			if err == nil {
				assert.Zero(t, publish.PacketID)
				assert.Equal(t, test.message.Payload, publish.Payload)
			}
		})
	}
}

// TestMessageProperties proves that each field of a message becomes its property.
func TestMessageProperties(t *testing.T) {
	t.Parallel()

	user := []UserProperty{{Key: "k", Value: "v"}}

	tests := []struct {
		name    string
		want    *packet.Properties
		message Message
	}{
		{"none", nil, Message{Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce, Retain: true}},
		{"content type", &packet.Properties{ContentType: "a/b"}, Message{ContentType: "a/b"}},
		{"response topic", &packet.Properties{ResponseTopic: "r"}, Message{ResponseTopic: "r"}},
		{"empty correlation data", &packet.Properties{CorrelationData: []byte{}}, Message{CorrelationData: []byte{}}},
		{"user properties", &packet.Properties{UserProperties: user}, Message{UserProperties: user}},
		{"expiry", &packet.Properties{MessageExpiryInterval: new(uint32(1))}, Message{Expiry: 1}},
		{"UTF-8", &packet.Properties{PayloadFormat: packet.FormatUTF8}, Message{UTF8: true}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, test.message.properties())
		})
	}
}
