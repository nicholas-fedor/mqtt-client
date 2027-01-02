// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSize proves that the content of a message counts in full.
func TestSize(t *testing.T) {
	t.Parallel()

	properties := &packet.Properties{
		ContentType: "12", ResponseTopic: "345", CorrelationData: []byte("6789"),
		UserProperties: []packet.UserProperty{{Key: "k", Value: "vv"}}, SubscriptionIdentifiers: []uint32{1, 2},
	}

	assert.Equal(t, overhead+8, Size(&packet.Publish{Topic: "abc", Payload: []byte("12345")}))
	assert.Equal(t, 2*overhead+21, Size(&packet.Publish{Topic: "a", Properties: properties}))
}

// TestQueue proves that a message can leave the queue from any place.
func TestQueue(t *testing.T) {
	t.Parallel()

	for name, order := range map[string][]int{
		"first": {0, 1, 2}, "last": {2, 1, 0}, "middle": {1, 0, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var waiting queue

			messages := []*Message{{size: 1}, {size: 2}, {size: 4}}
			for _, message := range messages {
				waiting.push(message)
			}

			assert.Equal(t, 7, waiting.size)

			for _, index := range order {
				waiting.remove(messages[index])
				messages[index].size = 0

				var left []*Message
				for message := waiting.first; message != nil; message = message.next {
					left = append(left, message)
				}

				var want []*Message

				for _, message := range messages {
					if message.size > 0 {
						want = append(want, message)
					}
				}

				assert.Equal(t, want, left)
			}

			assert.Zero(t, waiting)
		})
	}
}

// TestMessageExpiry proves that the broker gets the rest of the lifetime, that an expired message is not
// sent, and that one that was sent before is sent again all the same [MQTT-4.3.3-7].
func TestMessageExpiry(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	expiring := func(topic string) *packet.Publish {
		publish := message(topic, packet.AtLeastOnce, 0)
		publish.Properties = &packet.Properties{MessageExpiryInterval: new(uint32(10)), ContentType: "x"}

		return publish
	}

	sent := rig.queue(expiring("a"))
	rig.now = rig.now.Add(2500 * time.Millisecond)

	packets := rig.next()
	require.Len(t, packets, 1)

	publish, ok := packets[0].(*packet.Publish)
	require.True(t, ok)
	assert.Equal(t, uint32(8), *publish.Properties.MessageExpiryInterval)
	assert.Equal(t, "x", publish.Properties.ContentType)
	assert.Equal(t, uint32(10), *sent.publish.Properties.MessageExpiryInterval)

	expired := rig.queue(expiring("b"))
	rig.now = rig.now.Add(10 * time.Second)
	assert.Empty(t, rig.next())
	assertFailed(t, expired, ErrExpired)
	require.NotErrorIs(t, expired.Outcome().Err, ErrUnconfirmed)

	rig.reconnect()

	packets = rig.next()
	require.Len(t, packets, 1)

	publish, ok = packets[0].(*packet.Publish)
	require.True(t, ok)
	assert.Zero(t, *publish.Properties.MessageExpiryInterval)
	assert.False(t, isDone(sent.Done()))
}

// TestMessageDetach proves that a message then shares no memory with the caller.
func TestMessageDetach(t *testing.T) {
	t.Parallel()

	// Each case has the properties of a message, or nil for none.
	tests := []struct {
		properties *packet.Properties
		name       string
	}{
		{nil, "payload"},
		{
			&packet.Properties{
				CorrelationData: []byte("c"), UserProperties: []packet.UserProperty{{Key: "k", Value: "v"}},
			}, "payload and properties",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			publish := packet.Publish{Properties: test.properties, Topic: "t", Payload: []byte("p")}
			message := &Message{publish: publish}
			message.detach()
			assert.Equal(t, publish, message.publish)

			publish.Payload[0] = 'x'

			assert.Equal(t, "p", string(message.publish.Payload))

			if test.properties == nil {
				return
			}

			test.properties.CorrelationData[0], test.properties.UserProperties[0].Key = 'x', "x"

			assert.Equal(t, "c", string(message.publish.Properties.CorrelationData))
			assert.Equal(t, "k", message.publish.Properties.UserProperties[0].Key)
		})
	}
}
