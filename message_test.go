// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestMessageClone proves that a copy shares no memory with the message.
func TestMessageClone(t *testing.T) {
	t.Parallel()

	message := Message{
		Topic: "t", Payload: []byte("p"), CorrelationData: []byte("c"), UserProperties: []UserProperty{{Key: "k", Value: "v"}},
	}
	clone := message.clone()
	assert.Equal(t, &message, clone)

	message.Payload[0], message.CorrelationData[0], message.UserProperties[0].Key = 'x', 'x', "x"

	assert.Equal(t, "p", string(clone.Payload))
	assert.Equal(t, "c", string(clone.CorrelationData))
	assert.Equal(t, "k", clone.UserProperties[0].Key)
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

// TestSeconds proves that a time is rounded up, so that nothing ends early.
func TestSeconds(t *testing.T) {
	t.Parallel()

	assert.Equal(t, uint32(0), seconds(0))
	assert.Equal(t, uint32(1), seconds(1))
	assert.Equal(t, uint32(1), seconds(time.Second))
	assert.Equal(t, uint32(2), seconds(time.Second+1))
	assert.Equal(t, uint32(math.MaxUint32), seconds(math.MaxUint32*time.Second))
	assert.Equal(t, uint32(math.MaxUint32), seconds(math.MaxInt64))
}
