// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// received returns the messages that arrive at a client, and the configuration of that client. The application
// acknowledges them.
func received() (<-chan *Delivery, Config) {
	deliveries := make(chan *Delivery, 100)

	return deliveries, Config{ManualAck: true, Handler: HandlerFunc(func(_ context.Context, delivery *Delivery) {
		deliveries <- delivery
	})}
}

// TestDelivery proves that the application gets everything that the broker says about a message.
func TestDelivery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		deliveries, config := received()
		_, broker := opened(t, config, accepted)

		broker.Send(
			published(
				0x3B, "t", 1, "p", wire.Property(0x01, []byte{1}), wire.Property(0x02, wire.U32(90)),
				wire.Property(0x03, wire.Data("text/plain")), wire.Property(0x08, wire.Data("r")),
				wire.Property(0x09, wire.Data("id")), wire.Property(0x0B, []byte{5}), wire.Property(0x0B, []byte{6}),
				wire.Pair("k", "v"),
			),
			published(0x30, "t", 0, "", wire.Property(0x02, wire.U32(0))),
			published(0x30, "t", 0, ""),
		)

		first := <-deliveries
		assert.Equal(t, Message{
			Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce, Retain: true, UTF8: true, Expiry: 90 * time.Second,
			ContentType: "text/plain", ResponseTopic: "r", CorrelationData: []byte("id"),
			UserProperties: []UserProperty{{Key: "k", Value: "v"}},
		}, first.Message)
		assert.Equal(t, []uint32{5, 6}, first.SubscriptionIdentifiers)
		assert.True(t, first.Duplicate)

		assert.Positive(t, (<-deliveries).Expiry, "a message that is about to expire differs from the next one")
		assert.Equal(t, Message{Topic: "t", Payload: []byte{}}, (<-deliveries).Message)
	})
}

// TestDeliveryReject proves that the broker learns why the application does not accept a message.
func TestDeliveryReject(t *testing.T) {
	t.Parallel()

	explained := wire.Properties(wire.Property(0x1F, wire.Data("full")))

	tests := []struct {
		name            string
		message, answer []byte
	}{
		{"QoS 0", published(0x30, "t", 0, ""), nil},
		{"QoS 1", published(0x32, "t", 1, ""), wire.Packet(0x40, wire.U16(1), []byte{0x97}, explained)},
		{"QoS 2", published(0x34, "t", 1, ""), wire.Packet(0x50, wire.U16(1), []byte{0x97}, explained)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				deliveries, config := received()
				client, broker := opened(t, config, accepted)

				broker.Send(test.message)

				delivery := <-deliveries
				require.NoError(t, delivery.Reject(packet.QuotaExceeded, "full"))
				delivery.Ack()

				if test.answer != nil {
					broker.Expect(test.answer)
				}

				assertUsable(t, client, broker)
			})
		})
	}
}

// TestDeliveryRejectIn311 proves that a rejection that the version does not have is an error, and that the
// application can still acknowledge the message.
func TestDeliveryRejectIn311(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		deliveries, config := received()

		config.Version = V311

		_, broker := opened(t, config, accepted311)

		broker.Send(wire.Packet(0x32, wire.Data("t"), wire.U16(1)))

		delivery := <-deliveries
		require.ErrorIs(t, delivery.Reject(packet.QuotaExceeded, ""), ErrUnsupported)
		delivery.Ack()
		broker.Expect(wire.Packet(0x40, wire.U16(1)))
	})
}

// TestDeliveryOfTheApplication proves that a message that the application makes itself can be acknowledged.
func TestDeliveryOfTheApplication(t *testing.T) {
	t.Parallel()

	delivery := &Delivery{Topic: "t"}
	delivery.Ack()
	require.NoError(t, delivery.Reject(packet.QuotaExceeded, "full"))
}
