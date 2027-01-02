// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// publishing publishes a message in a goroutine and returns the error later.
func publishing(ctx context.Context, client *Client, message Message) <-chan error {
	return start(func() error {
		_, err := client.Publish(ctx, message)

		return err
	})
}

// TestPublish proves the exchange of a message at each QoS in both versions, and what its call returns. In
// 3.1.1 it needs nothing beyond the specification [MQTT-7.0.0-2].
func TestPublish(t *testing.T) {
	t.Parallel()

	reason := wire.Properties(wire.Property(0x1F, wire.Data("why")), wire.Pair("k", "v"))
	explained := Result{Reason: "why", UserProperties: []UserProperty{{Key: "k", Value: "v"}}, Code: 0x10}

	tests := []struct {
		name string
		// sent and answers take turns.
		sent, answers [][]byte
		want          Result
		message       Message
		version       Version
	}{
		{
			"QoS 0",
			[][]byte{published(0x31, "t", 0, "p")},
			nil,
			Result{},
			Message{Topic: "t", Payload: []byte("p"), Retain: true},
			V5,
		},
		{
			"QoS 1",
			[][]byte{published(0x32, "t", 1, "p")},
			[][]byte{wire.Packet(0x40, wire.U16(1), []byte{0x10}, reason)},
			explained,
			Message{Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce},
			V5,
		},
		{
			"QoS 2",
			[][]byte{published(0x34, "t", 1, "p"), wire.Packet(0x62, wire.U16(1))},
			[][]byte{wire.Packet(0x50, wire.U16(1), []byte{0x10}, reason), wire.Packet(0x70, wire.U16(1))},
			explained,
			Message{Topic: "t", Payload: []byte("p"), QoS: ExactlyOnce},
			V5,
		},
		{
			"QoS 0 in 3.1.1",
			[][]byte{message311(0x30, "t", 0, "p")},
			nil,
			Result{},
			Message{Topic: "t", Payload: []byte("p")},
			V311,
		},
		{
			"QoS 1 in 3.1.1",
			[][]byte{message311(0x33, "t", 1, "p")},
			[][]byte{wire.Packet(0x40, wire.U16(1))},
			Result{},
			Message{Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce, Retain: true},
			V311,
		},
		{
			"QoS 2 in 3.1.1",
			[][]byte{message311(0x34, "t", 1, "p"), wire.Packet(0x62, wire.U16(1))},
			[][]byte{wire.Packet(0x50, wire.U16(1)), wire.Packet(0x70, wire.U16(1))},
			Result{},
			Message{Topic: "t", Payload: []byte("p"), QoS: ExactlyOnce},
			V311,
		},
		{
			// The broker chooses the Subscription Identifier, so there is none [MQTT-3.3.4-6].
			"every option",
			[][]byte{published(
				0x33, "t", 1, "p", wire.Property(0x01, []byte{1}), wire.Property(0x02, wire.U32(90)),
				wire.Property(0x03, wire.Data("text/plain")), wire.Property(0x08, wire.Data("r")),
				wire.Property(0x09, wire.Data("id")), wire.Pair("k", "v"),
			)},
			[][]byte{wire.Packet(0x40, wire.U16(1))},
			Result{},
			Message{
				Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce, Retain: true, UTF8: true, Expiry: 90 * time.Second,
				ContentType: "text/plain", ResponseTopic: "r", CorrelationData: []byte("id"),
				UserProperties: []UserProperty{{Key: "k", Value: "v"}},
			},
			V5,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var got Result

				client, broker := opened(t, Config{Version: test.version}, acceptedIn(test.version))
				result := start(func() error {
					var err error

					got, err = client.Publish(t.Context(), test.message)

					return err
				})

				for index, sent := range test.sent {
					synctest.Wait()
					assert.Empty(t, result, "the exchange is not over")
					broker.Expect(sent)

					if index < len(test.answers) {
						broker.Send(test.answers[index])
					}
				}

				require.NoError(t, <-result)
				assert.Equal(t, test.want, got)
			})
		})
	}
}

// TestPublishRefusal proves that the reason of the broker reaches the caller at once.
func TestPublishRefusal(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		begin := time.Now()
		result := publishing(t.Context(), client, Message{Topic: "t", QoS: AtLeastOnce})

		broker.Expect(published(0x32, "t", 1, ""))
		broker.Send(wire.Packet(0x40, wire.U16(1), []byte{0x87}, wire.Properties(wire.Property(0x1F, wire.Data("no")))))

		err := <-result
		require.EqualError(t, err, `broker refused the message for "t": Not authorized (0x87): "no"`)
		assertReason(t, packet.NotAuthorized, err)
		require.NotErrorIs(t, err, ErrUnconfirmed)
		assert.Zero(t, time.Since(begin))
	})
}

// TestPublishMistake proves that a message that cannot be sent fails without a connection.
func TestPublishMistake(t *testing.T) {
	t.Parallel()

	client := clientFor(t, wire.NewNetwork(t), Config{Version: V311})

	_, err := client.Publish(t.Context(), Message{Topic: "t/#"})
	require.ErrorIs(t, err, packet.ErrMalformed)

	publication, err := client.PublishAsync(t.Context(), Message{Topic: "t", ContentType: "text/plain"})
	require.ErrorIs(t, err, ErrUnsupported)
	assert.Nil(t, publication)
}

// TestPublishUnsupported proves that a message fails when the connection turns out not to carry it.
func TestPublishUnsupported(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    error
		name    string
		answer  []byte
		message Message
	}{
		{
			ErrUnsupported, "retained", acceptedWith(wire.Property(0x25, []byte{0})), Message{Topic: "t", Retain: true},
		},
		{
			ErrUnsupported, "QoS", acceptedWith(wire.Property(0x24, []byte{1})), Message{Topic: "t", QoS: ExactlyOnce},
		},
		{
			ErrRequestTooLarge,
			"size",
			acceptedWith(wire.Property(0x27, wire.U32(20))),
			Message{Topic: "t", Payload: make([]byte, 20)},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{}, test.answer)

				require.ErrorIs(t, <-publishing(t.Context(), client, test.message), test.want)
				assertUsable(t, client, broker)
			})
		})
	}
}

// TestPublishWhenTheBrokerSendsTooMuch proves that a message does not count as too large when it is a packet of the
// broker that is above the limit of the client.
func TestPublishWhenTheBrokerSendsTooMuch(t *testing.T) {
	t.Parallel()

	// The cases tell how the session goes on. One that lasts keeps the message until the call gives up.
	for name, config := range map[string]Config{
		"session lost": {MaximumPacketSize: 50, Retry: NoRetry},
		"session kept": lasting(Config{MaximumPacketSize: 50}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, config, accepted)

				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()

				result := publishing(ctx, client, Message{Topic: "t", QoS: AtLeastOnce})

				broker.Receive()
				broker.Send(wire.Packet(0x30, make([]byte, 100)))
				broker.Expect(disconnect(0x95))
				broker.Close()

				err := <-result
				require.ErrorIs(t, err, ErrTooLarge)
				require.ErrorIs(t, err, ErrConnectionLost)
				require.NotErrorIs(t, err, ErrRequestTooLarge)
			})
		})
	}
}

// TestPublishOlderVersion proves that an option of 5.0 fails when the broker has only 3.1.1.
func TestPublishOlderVersion(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, network, result := connecting(t, Config{})
		publishing := publishing(t.Context(), client, Message{Topic: "t", ContentType: "text/plain"})

		broker := network.Accept()
		broker.Receive()
		broker.Send(refusedV5)
		accept(t, network, result, accepted311)
		require.ErrorIs(t, <-publishing, ErrUnsupported)
	})
}

// TestPublishBeforeConnect proves that a message waits for a connection, and that the client has a copy of
// it.
func TestPublishBeforeConnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{})
		payload := []byte("p")

		publication, err := client.PublishAsync(t.Context(), Message{Topic: "a", Payload: payload})
		require.NoError(t, err)

		payload[0] = 'x'

		waiting := publishing(t.Context(), client, Message{Topic: "b"})

		synctest.Wait()

		broker := accept(t, network, start(func() error { return client.Connect(t.Context()) }), accepted)
		broker.Expect(published(0x30, "a", 0, "p"), published(0x30, "b", 0, ""))
		require.NoError(t, <-waiting)

		got, err := publication.Wait(t.Context())
		require.NoError(t, err)
		assert.Equal(t, Result{}, got)
	})
}

// TestPublishWithdrawn proves that the end of the context takes back a message that was not sent.
func TestPublishWithdrawn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{OnError: func(err error) { t.Errorf("unexpected: %v", err) }})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)

		defer cancel()

		_, err := client.Publish(ctx, Message{Topic: "t", QoS: AtLeastOnce})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, ErrUnconfirmed)

		broker := accept(t, network, start(func() error { return client.Connect(t.Context()) }), accepted)
		assertUsable(t, client, broker)
	})
}

// TestPublishUnconfirmed proves that the end of the context does not take back a message that was sent.
// What becomes of it goes to OnError.
func TestPublishUnconfirmed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// want is the text of the error that OnError gets.
		want   string
		answer []byte
	}{
		{"delivered", "", wire.Packet(0x40, wire.U16(1))},
		{
			"refused", `broker refused the message for "t": Quota exceeded (0x97)`,
			wire.Packet(0x40, wire.U16(1), []byte{0x97}, wire.Properties()),
		},
		{
			"connection lost",
			`message for "t": message not confirmed: connection lost: broker ended the connection: Unspecified error (0x80)`,
			disconnect(0x80),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var reports []string

				client, broker := opened(t, Config{OnError: func(err error) { reports = append(reports, err.Error()) }}, accepted)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)

				defer cancel()

				result := publishing(ctx, client, Message{Topic: "t", QoS: AtLeastOnce})
				broker.Expect(published(0x32, "t", 1, ""))

				err := <-result
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.ErrorIs(t, err, ErrUnconfirmed)
				synctest.Wait()
				assert.Empty(t, reports)

				broker.Send(test.answer)
				synctest.Wait()

				if test.want == "" {
					assert.Empty(t, reports)
				} else {
					assert.Equal(t, []string{test.want}, reports)
				}
			})
		})
	}
}

// TestPublishKeepsNoReference proves that the caller can use the memory of a message again after the call, even when the
// client has to send the message once more.
func TestPublishKeepsNoReference(t *testing.T) {
	t.Parallel()

	// The cases are the QoS levels at which a message is sent again, with the first byte of its packet.
	for qos, first := range map[QoS]byte{AtLeastOnce: 0x32, ExactlyOnce: 0x34} {
		t.Run(qos.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, connected := connecting(t, lasting(Config{}))
				broker := accept(t, network, connected, accepted)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)

				defer cancel()

				message := Message{
					Topic: "t", Payload: []byte("p"), CorrelationData: []byte("c"),
					UserProperties: []UserProperty{{Key: "k", Value: "v"}}, QoS: qos,
				}
				properties := [][]byte{
					wire.Property(0x09, wire.Data("c")), wire.Pair("k", "v"),
				}

				result := publishing(ctx, client, message)
				broker.Expect(published(first, "t", 1, "p", properties...))
				require.ErrorIs(t, <-result, ErrUnconfirmed)

				message.Payload[0], message.CorrelationData[0], message.UserProperties[0].Key = 'x', 'x', "x"

				broker.Close()

				broker = again(t, network, V5, resumed)
				broker.Expect(published(first|0x08, "t", 1, "p", properties...))
			})
		})
	}
}

// TestPublishConnectionLost proves that a call does not outlive the connection that carries its message.
func TestPublishConnectionLost(t *testing.T) {
	t.Parallel()

	for _, qos := range []QoS{AtMostOnce, AtLeastOnce, ExactlyOnce} {
		t.Run(qos.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{}, accepted)
				result := publishing(t.Context(), client, Message{Topic: "t", QoS: qos})

				synctest.Wait()
				broker.Close()

				err := <-result
				require.ErrorIs(t, err, ErrConnectionLost)
				require.ErrorIs(t, err, ErrUnconfirmed)
			})
		})
	}
}

// TestPublishClosed proves that Disconnect ends the calls that wait, and that later ones fail.
func TestPublishClosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, acceptedWith(wire.Property(0x21, wire.U16(1))))
		sent := publishing(t.Context(), client, Message{Topic: "a", QoS: AtLeastOnce})

		broker.Expect(published(0x32, "a", 1, ""))

		waiting := publishing(t.Context(), client, Message{Topic: "b", QoS: AtLeastOnce})

		synctest.Wait()

		result := start(func() error { return client.Disconnect(t.Context()) })

		err := <-sent
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, err, ErrUnconfirmed)

		err = <-waiting
		require.ErrorIs(t, err, ErrClosed)
		require.NotErrorIs(t, err, ErrUnconfirmed)

		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)

		_, err = client.Publish(t.Context(), Message{Topic: "t"})
		require.Equal(t, ErrClosed, err)
	})
}

// TestPublishClosedDuringAWrite proves that Disconnect ends a call at once whose message the broker does not
// read.
func TestPublishClosedDuringAWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		result := publishing(t.Context(), client, Message{Topic: "t"})

		synctest.Wait()

		begin := time.Now()
		disconnected := start(func() error { return client.Disconnect(t.Context()) })

		err := <-result
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, err, ErrUnconfirmed)
		assert.Zero(t, time.Since(begin))

		broker.Expect(published(0x30, "t", 0, ""), normalEnd)
		broker.Close()
		require.NoError(t, <-disconnected)
	})
}

// TestPublishQueueFull proves that a call waits while the queue is full, and that its context ends the wait.
func TestPublishQueueFull(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{MaximumQueueSize: 1}, accepted)

		// The writer has the first message, and the second one waits.
		for _, topic := range []string{"a", "b"} {
			_, err := client.PublishAsync(t.Context(), Message{Topic: topic})
			require.NoError(t, err)
			synctest.Wait()
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		_, err := client.PublishAsync(ctx, Message{Topic: "c"})
		require.ErrorIs(t, err, context.DeadlineExceeded)

		result := publishing(t.Context(), client, Message{Topic: "d"})
		broker.Expect(published(0x30, "a", 0, ""), published(0x30, "b", 0, ""), published(0x30, "d", 0, ""))
		require.NoError(t, <-result)
	})
}

// TestPublishTopicAlias proves that a topic becomes a number after its first message.
func TestPublishTopicAlias(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{OutboundTopicAliases: 5}, acceptedWith(wire.Property(0x22, wire.U16(1))))

		for range 2 {
			_, err := client.PublishAsync(t.Context(), Message{Topic: "home/door"})
			require.NoError(t, err)
		}

		alias := wire.Property(0x23, wire.U16(1))
		broker.Expect(published(0x30, "home/door", 0, "", alias), published(0x30, "", 0, "", alias))
	})
}

// TestPublicationWait proves that the end of a wait leaves the message on its way, and that a known outcome
// counts more than the end of the context.
func TestPublicationWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)

		defer cancel()

		publication, err := client.PublishAsync(ctx, Message{Topic: "t", QoS: AtLeastOnce})
		require.NoError(t, err)
		broker.Expect(published(0x32, "t", 1, ""))

		_, err = publication.Wait(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		broker.Send(wire.Packet(0x40, wire.U16(1), []byte{0x10}))
		<-publication.Done()

		for range 20 {
			result, err := publication.Wait(ctx)
			require.NoError(t, err)
			assert.Equal(t, packet.NoMatchingSubscribers, result.Code)
		}
	})
}

// assertUsable checks that the next thing on the connection is a message that the test publishes now.
func assertUsable(t *testing.T, client *Client, broker *wire.Broker) {
	t.Helper()

	result := publishing(t.Context(), client, Message{Topic: "usable"})

	broker.Expect(published(0x30, "usable", 0, ""))
	require.NoError(t, <-result)
}

// TestPublishAllocations pins the memory of a call at QoS 0. The call allocates the message in the queue and its
// channel. The broker only discards, so that nothing else allocates. The test does not run in parallel,
// because the memory of other tests would count too. It repeats the call 1000 times, because the race detector makes a
// pool drop some of what it gets.
func TestPublishAllocations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		near, far := net.Pipe()
		client := clientFor(t, nil, Config{
			Dial: func(context.Context, string, string) (net.Conn, error) { return near, nil },
		})

		result := start(func() error { return client.Connect(t.Context()) })
		broker := wire.NewBroker(t, far)

		broker.Receive()
		broker.Send(accepted)
		require.NoError(t, <-result)

		go func() { _, _ = io.Copy(io.Discard, far) }()

		message := Message{Topic: "t", Payload: []byte("p")}

		assert.InDelta(t, 2, testing.AllocsPerRun(1000, func() {
			_, err := client.Publish(t.Context(), message)
			require.NoError(t, err)
		}), 0)
	})
}
