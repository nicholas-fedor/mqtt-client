// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// handling returns a handler that takes a time for each message, and a function for the topics of those that it
// is done with. It fails the test when it gets two at once.
func handling(t *testing.T, takes time.Duration) (Handler, func() []string) {
	t.Helper()

	var (
		topics []string
		busy   bool
		mu     sync.Mutex
	)

	return HandlerFunc(func(ctx context.Context, delivery *Delivery) {
			assert.False(t, busy, "the messages come one at a time")

			busy = true

			select {
			case <-time.After(takes):
				mu.Lock()

				topics = append(topics, delivery.Topic)

				mu.Unlock()
			case <-ctx.Done():
			}

			busy = false
		}), func() []string {
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()

			return slices.Clone(topics)
		}
}

// TestConsume proves the exchange of a message at each QoS in both versions. The client acknowledges it when
// the handler is done.
func TestConsume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// sent and answers take turns.
		sent, answers [][]byte
		version       Version
	}{
		{"QoS 0", [][]byte{published(0x30, "t", 0, "p")}, nil, V5},
		{"QoS 1", [][]byte{published(0x32, "t", 7, "p")}, [][]byte{wire.Packet(0x40, wire.U16(7))}, V5},
		{
			"QoS 2",
			[][]byte{published(0x34, "t", 7, "p"), wire.Packet(0x62, wire.U16(7))},
			[][]byte{wire.Packet(0x50, wire.U16(7)), wire.Packet(0x70, wire.U16(7))},
			V5,
		},
		{"QoS 0 in 3.1.1", [][]byte{wire.Packet(0x30, wire.Data("t"), []byte("p"))}, nil, V311},
		{
			"QoS 1 in 3.1.1",
			[][]byte{wire.Packet(0x32, wire.Data("t"), wire.U16(7), []byte("p"))},
			[][]byte{wire.Packet(0x40, wire.U16(7))},
			V311,
		},
		{
			"QoS 2 in 3.1.1",
			[][]byte{wire.Packet(0x34, wire.Data("t"), wire.U16(7), []byte("p")), wire.Packet(0x62, wire.U16(7))},
			[][]byte{wire.Packet(0x50, wire.U16(7)), wire.Packet(0x70, wire.U16(7))},
			V311,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				handler, topics := handling(t, time.Second)
				client, broker := opened(t, Config{Version: test.version, Handler: handler}, acceptedIn(test.version))
				begin := time.Now()

				for index, sent := range test.sent {
					broker.Send(sent)

					if index < len(test.answers) {
						broker.Expect(test.answers[index])
						assert.Equal(t, time.Second, time.Since(begin))
					}
				}

				time.Sleep(time.Second)
				assert.Equal(t, []string{"t"}, topics())
				assert.Zero(t, client.Dropped())
			})
		})
	}
}

// TestConsumeSlowly proves that a slow handler holds up neither the keep alive nor the exchange of another
// message, also when that message expires in the meantime [MQTT-4.3.3-13].
func TestConsumeSlowly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		handler, topics := handling(t, time.Hour)
		_, broker := opened(t, Config{Handler: handler, KeepAlive: 50 * time.Minute}, accepted)
		expiry := wire.Property(0x02, wire.U32(1))

		broker.Send(published(0x30, "a", 0, ""), published(0x34, "b", 1, "", expiry), published(0x32, "c", 2, ""))

		for range 3 {
			broker.Expect(pingReq)
			broker.Send(pingResp)
		}

		assert.Equal(t, []string{"a"}, topics())
		broker.Expect(wire.Packet(0x50, wire.U16(1)))
		broker.Send(wire.Packet(0x62, wire.U16(1)))
		broker.Expect(wire.Packet(0x70, wire.U16(1)))
		assert.Equal(t, []string{"a", "b"}, topics())
	})
}

// TestConsumeManually proves that the acknowledgements of the application go out in the order in which the
// messages arrived.
func TestConsumeManually(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		deliveries, config := received()
		client, broker := opened(t, config, accepted)

		broker.Send(published(0x32, "a", 1, ""), published(0x32, "b", 2, ""))

		first, second := <-deliveries, <-deliveries
		second.Ack()
		assertUsable(t, client, broker)
		first.Ack()
		first.Ack()
		broker.Expect(wire.Packet(0x40, wire.U16(1)), wire.Packet(0x40, wire.U16(2)))
		assertUsable(t, client, broker)
	})
}

// TestConsumeTooSlowly proves that messages at QoS 0 are dropped while the queue is full, that those with an
// acknowledgement are not, and that the application learns about it once a minute.
func TestConsumeTooSlowly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reports []error

		handler, topics := handling(t, time.Minute)
		client, broker := opened(t, Config{
			Handler: handler, MaximumQueueSize: 1, KeepAlive: NoKeepAlive,
			OnError: func(err error) { reports = append(reports, err) },
		}, accepted)

		send := func(packets ...[]byte) {
			for _, next := range packets {
				broker.Send(next)
				synctest.Wait()
			}
		}

		// The handler has the first message, and an empty queue takes the second one.
		send(published(0x30, "a", 0, ""), published(0x30, "b", 0, ""), published(0x30, "c", 0, ""))
		send(published(0x32, "d", 1, ""), published(0x30, "e", 0, ""))
		assert.Equal(t, uint64(2), client.Dropped())
		require.Len(t, reports, 1)
		require.ErrorIs(t, reports[0], ErrDropped)
		require.EqualError(t, reports[0], "message dropped: message for c: queue is full")

		broker.Expect(wire.Packet(0x40, wire.U16(1)))
		assert.Equal(t, []string{"a", "b", "d"}, topics())

		send(published(0x30, "f", 0, ""), published(0x30, "g", 0, ""), published(0x30, "h", 0, ""))
		assert.Equal(t, uint64(3), client.Dropped())
		require.Len(t, reports, 2)
		require.ErrorContains(t, reports[1], "message for h")
	})
}

// TestConsumeWithoutAHandler proves that a client that only publishes acknowledges the messages of an earlier
// session, whether it makes use of them or not [MQTT-4.5.0-2].
func TestConsumeWithoutAHandler(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reports []string

		client, broker := opened(t, Config{OnError: func(err error) { reports = append(reports, err.Error()) }}, accepted)

		broker.Send(published(0x32, "a", 1, ""), published(0x34, "b", 2, ""), published(0x30, "c", 0, ""))
		broker.Expect(wire.Packet(0x40, wire.U16(1)), wire.Packet(0x50, wire.U16(2)))
		synctest.Wait()
		assert.Equal(t, uint64(3), client.Dropped())
		assert.Equal(t, []string{"message dropped: message for a: no Handler"}, reports)
	})
}

// TestConsumeLimits proves that the broker learns the limits of the client, and that the connection ends when
// it exceeds one.
func TestConsumeLimits(t *testing.T) {
	t.Parallel()

	alias := func(number int) []byte { return wire.Property(0x23, wire.U16(number)) }

	tests := []struct {
		want error
		name string
		// last breaks the rule.
		last, farewell []byte
	}{
		{packet.ErrReceiveMaximum, "Receive Maximum", published(0x32, "c", 2, ""), disconnect(0x93)},
		{packet.ErrTopicAlias, "topic alias", published(0x30, "c", 0, "", alias(2)), disconnect(0x94)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				handler, topics := handling(t, time.Second)
				client, network, result := connecting(t, Config{Handler: handler, ReceiveMaximum: 1, InboundTopicAliases: 1})

				broker := network.Accept()
				broker.Expect(wire.Packet(
					0x10, wire.Data("MQTT"), []byte{5, 2}, wire.U16(60),
					wire.Properties(wire.Property(0x21, wire.U16(1)), wire.Property(0x22, wire.U16(1))), wire.Data("c"),
				))
				broker.Send(accepted)
				require.NoError(t, <-result)

				broker.Send(published(0x30, "home/door", 0, "", alias(1)), published(0x32, "", 1, "", alias(1)))
				broker.Expect(wire.Packet(0x40, wire.U16(1)))
				assert.Equal(t, []string{"home/door", "home/door"}, topics())

				broker.Send(published(0x32, "b", 1, ""), test.last)
				broker.Expect(test.farewell)
				broker.Close()
				<-client.Done()
				require.ErrorIs(t, client.Err(), test.want)
			})
		})
	}
}

// TestConsumeUntilTheEnd proves that Disconnect does not wait for a handler, and that the messages after that
// one are left to the broker.
func TestConsumeUntilTheEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var topics []string

		client, broker := opened(t, Config{Handler: HandlerFunc(func(ctx context.Context, delivery *Delivery) {
			topics = append(topics, delivery.Topic)

			<-ctx.Done()
			assert.Equal(t, ErrClosed, context.Cause(ctx))
			time.Sleep(time.Hour)
		})}, accepted)

		broker.Send(published(0x32, "a", 1, ""), published(0x32, "b", 2, ""))
		synctest.Wait()

		result := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
		time.Sleep(2 * time.Hour)
		assert.Equal(t, []string{"a"}, topics)
		assert.Zero(t, client.Dropped())
	})
}

// TestConsumeAndDisconnect proves that a handler can disconnect with its own context. The broker still gets the
// DISCONNECT packet, so it does not publish the will.
func TestConsumeAndDisconnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var client *Client

		result := make(chan error, 1)
		ended := make(chan error, 1)

		connected, broker := opened(t, Config{Handler: HandlerFunc(func(ctx context.Context, _ *Delivery) {
			result <- client.Disconnect(ctx)

			<-ctx.Done()
			ended <- context.Cause(ctx)
		})}, accepted)

		client = connected

		broker.Send(published(0x30, "a", 0, ""))
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
		assert.Equal(t, ErrClosed, <-ended)
	})
}

// TestConsumeAborted proves that a message is not acknowledged when its handler gives up because the client stops.
func TestConsumeAborted(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{Handler: HandlerFunc(func(ctx context.Context, _ *Delivery) {
			<-ctx.Done()
		})}, accepted)

		broker.Send(published(0x32, "a", 1, ""))
		synctest.Wait()

		result := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestConsumeAfterTheClientStops proves that the messages that wait when the client stops on its own are counted
// and reported.
func TestConsumeAfterTheClientStops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reports []error

		handler, topics := handling(t, time.Hour)
		client, broker := opened(t, Config{
			Handler: handler, OnError: func(err error) { reports = append(reports, err) },
		}, accepted)

		broker.Send(published(0x30, "a", 0, ""), published(0x30, "b", 0, ""), published(0x32, "c", 1, ""))
		synctest.Wait()
		broker.Close()
		<-client.Done()
		assert.Empty(t, topics())
		assert.Equal(t, uint64(2), client.Dropped())
		require.Len(t, reports, 1)
		require.ErrorIs(t, reports[0], ErrDropped)
		require.ErrorIs(t, reports[0], ErrConnectionLost)
		require.ErrorContains(t, reports[0], "message for b")
	})
}
