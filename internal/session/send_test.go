// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSendOrder proves that messages go out in the order of the calls, also behind one that the limit of
// the broker holds back [MQTT-3.3.4-7, MQTT-4.9.0-1, MQTT-4.9.0-2].
func TestSendOrder(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.SendMaximum = 2 })
	first := rig.publish("a", packet.AtMostOnce)

	rig.publish("b", packet.AtLeastOnce)
	rig.publish("c", packet.ExactlyOnce)
	rig.publish("d", packet.AtLeastOnce)

	last := rig.publish("e", packet.AtMostOnce)

	rig.expect(
		message("a", packet.AtMostOnce, 0), message("b", packet.AtLeastOnce, 1), message("c", packet.ExactlyOnce, 2),
	)
	assertDelivered(t, first)
	assert.False(t, isDone(last.Done()))

	// Only the end of an exchange makes room. Nothing but messages waits for that [MQTT-3.3.4-8].
	rig.handle(&packet.PubRec{PacketID: 2})
	rig.Unsubscribe(&packet.Unsubscribe{Filters: []string{"x"}})
	rig.expect(&packet.PubRel{PacketID: 2}, &packet.Unsubscribe{Filters: []string{"x"}, PacketID: 3})

	rig.handle(&packet.PubComp{PacketID: 2})
	rig.expect(message("d", packet.AtLeastOnce, 4), message("e", packet.AtMostOnce, 0))
	assertDelivered(t, last)
}

// TestSendWithoutIdentifier proves that a message waits until a packet identifier is free.
func TestSendWithoutIdentifier(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.next()

	for rig.outbox.identifiers.free() {
		rig.outbox.identifiers.take()
	}

	rig.publish("a", packet.AtLeastOnce)
	rig.Subscribe(subscribeTo(0, "a"))
	rig.expect()

	rig.outbox.identifiers.release(5)
	rig.expect(subscribeTo(5, "a"))

	rig.outbox.identifiers.release(6)
	rig.expect(message("a", packet.AtLeastOnce, 6))
}

// TestSendRefused proves that a message that the broker does not support fails, and that the next one goes
// out all the same.
func TestSendRefused(t *testing.T) {
	t.Parallel()

	retained := message("a", packet.AtMostOnce, 0)
	retained.Retain = true

	described := message("a", packet.AtLeastOnce, 0)
	described.Properties = &packet.Properties{ContentType: "text"}

	tests := []struct {
		publish *packet.Publish
		want    error
		change  func(terms *Terms)
		name    string
	}{
		{
			retained, packet.ErrUnsupported, func(terms *Terms) { terms.Retain = false }, "retained message",
		},
		{
			message("a", packet.ExactlyOnce, 0), packet.ErrUnsupported,
			func(terms *Terms) { terms.MaximumQoS = packet.AtLeastOnce }, "QoS",
		},
		{
			described, packet.ErrUnsupported, func(terms *Terms) { terms.Version = packet.V311 }, "property in 3.1.1",
		},
		{
			message(strings.Repeat("a", 50), packet.AtLeastOnce, 0), packet.ErrTooLarge,
			func(terms *Terms) { terms.MaximumPacketSize = 50 }, "size [MQTT-3.2.2-15]",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, test.change)
			refused := rig.Publish(test.publish, rig.now)

			rig.publish("b", packet.AtMostOnce)
			rig.expect(message("b", packet.AtMostOnce, 0))
			assertFailed(t, refused, test.want)
			require.NotErrorIs(t, refused.Outcome().Err, ErrUnconfirmed)
			assert.Equal(t, []string{"client"}, keys(rig.records))
			assert.Zero(t, rig.outbox.identifiers.count)
		})
	}
}

// TestSendAliases proves that a topic goes out once and then as its alias, on each connection anew.
func TestSendAliases(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.SendAliases = 1 })
	aliased := func(topic, payload string, id uint16) *packet.Publish {
		return &packet.Publish{
			Topic: topic, Payload: []byte(payload), QoS: packet.AtLeastOnce, PacketID: id,
			Properties: &packet.Properties{TopicAlias: 1},
		}
	}

	rig.publish("topic/1", packet.AtLeastOnce)
	rig.publish("topic/1", packet.AtLeastOnce)
	rig.publish("topic/2", packet.AtLeastOnce)
	rig.expect(aliased("topic/1", "topic/1", 1), aliased("", "topic/1", 2), aliased("topic/2", "topic/2", 3))

	rig.reconnect()

	again := []*packet.Publish{
		aliased("topic/1", "topic/1", 1), aliased("", "topic/1", 2), aliased("topic/2", "topic/2", 3),
	}
	for _, publish := range again {
		publish.Duplicate = true
	}

	rig.expect(again[0], again[1], again[2])
}

// TestSendAliasTooLarge proves that a message that has room for its topic only goes out without an alias.
func TestSendAliasTooLarge(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) {
		terms.SendAliases = 1
		terms.MaximumPacketSize = 18
	})

	rig.publish("abcde", packet.AtLeastOnce)
	rig.publish("abcd", packet.AtLeastOnce)
	rig.expect(message("abcde", packet.AtLeastOnce, 1), &packet.Publish{
		Topic: "abcd", Payload: []byte("abcd"), QoS: packet.AtLeastOnce, PacketID: 2,
		Properties: &packet.Properties{TopicAlias: 1},
	})
}

// TestSendBatches proves that a batch is full at 64 KiB, and that the rest follows in the next one.
func TestSendBatches(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})

	for range 3 {
		publish := message("a", packet.AtMostOnce, 0)
		publish.Payload = bytes.Repeat([]byte{1}, batchSize/2)
		rig.Publish(publish, rig.now)
	}

	assert.Len(t, rig.next(), 2)
	assert.True(t, rig.Ready())
	assert.Len(t, rig.next(), 1)
	assert.False(t, rig.Ready())
}

// TestSendUnstorable proves that a message whose record would be too large is not sent.
func TestSendUnstorable(t *testing.T) {
	t.Parallel()

	const (
		maxLength = 1<<28 - 1
		fields311 = 2 + 1 + 2
	)

	if math.MaxInt == math.MaxInt32 {
		t.Skip("the memory of a 32-bit system is too small")
	}

	rig := connected(t, func(terms *Terms) { terms.Version = packet.V311 })
	publish := message("a", packet.AtLeastOnce, 0)
	publish.Payload = make([]byte, maxLength-fields311)

	large := rig.Publish(publish, rig.now)
	rig.expect()
	assertFailed(t, large, packet.ErrTooLarge)
	assert.Zero(t, rig.outbox.identifiers.count)
}
