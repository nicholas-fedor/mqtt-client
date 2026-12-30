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

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSharedSessionRoom proves that calls wait for room in the queue in order, and what ends the wait.
func TestSharedSessionRoom(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		shared := newSharedSession(&Config{MaximumQueueSize: 1}, nil)
		first, err := shared.publish(t.Context(), &packet.Publish{Topic: "a"})
		require.NoError(t, err, "an empty queue takes a message of any size")

		publish := func(ctx context.Context, topic string) <-chan error {
			result := start(func() error {
				_, err := shared.publish(ctx, &packet.Publish{Topic: topic})

				return err
			})

			synctest.Wait()

			return result
		}

		ctx, cancel := context.WithCancelCause(t.Context())
		head := publish(ctx, "b")
		waiting := publish(ctx, "c")
		next := publish(t.Context(), "d")
		last := publish(t.Context(), "e")

		assert.Empty(t, head)
		cancel(errStub)
		require.ErrorIs(t, <-head, errStub, "it waits for room")
		require.ErrorIs(t, <-waiting, errStub, "it waits for its turn")

		require.ErrorIs(t, shared.abandon(first, errStub).Err, errStub)
		synctest.Wait()
		require.NoError(t, <-next)
		assert.Empty(t, last)

		shared.close(ErrClosed)
		require.ErrorIs(t, <-last, ErrClosed)
	})
}

// TestSharedSessionExpiryFromTheCall proves that the lifetime of a message goes on while its call waits
// for room.
func TestSharedSessionExpiryFromTheCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		shared := newSharedSession(&Config{MaximumQueueSize: 1}, nil)
		first, err := shared.publish(t.Context(), &packet.Publish{Topic: "a"})
		require.NoError(t, err)

		result := start(func() error {
			message, failure := shared.publish(t.Context(), &packet.Publish{
				Topic: "b", Properties: &packet.Properties{MessageExpiryInterval: new(uint32(1))},
			})
			if failure != nil {
				return failure
			}

			<-message.Done()

			return message.Outcome().Err
		})

		time.Sleep(2 * time.Second)
		shared.abandon(first, errStub)
		synctest.Wait()
		shared.begin(session.Terms{Version: V5, SendMaximum: 1})

		batch, err := shared.next(nil)
		require.NoError(t, err)
		assert.Empty(t, batch)
		require.ErrorIs(t, <-result, ErrExpired)
	})
}

// TestSharedSessionWakes proves that the writer learns of each change that gives it something to write.
func TestSharedSessionWakes(t *testing.T) {
	t.Parallel()

	shared := newSharedSession(&Config{MaximumQueueSize: 1 << 20}, nil)
	_, err := shared.publish(t.Context(), &packet.Publish{Topic: "a", QoS: AtLeastOnce})
	require.NoError(t, err)
	_, err = shared.publish(t.Context(), &packet.Publish{Topic: "b", QoS: AtLeastOnce})
	require.NoError(t, err)
	assert.Empty(t, shared.wake, "there is no connection")

	shared.begin(session.Terms{Version: V5, SendMaximum: 1, MaximumQoS: ExactlyOnce})
	assert.Len(t, shared.wake, 1)
	<-shared.wake

	batch, err := shared.next(nil)
	require.NoError(t, err)
	assert.NotEmpty(t, batch)
	shared.wrote()
	assert.Empty(t, shared.wake, "the broker takes one message at a time")

	require.NoError(t, shared.handle(&packet.PubAck{PacketID: 1}))
	assert.Len(t, shared.wake, 1)
}

// TestSharedSessionFails proves that the writer learns of an answer that the broker does not accept.
func TestSharedSessionFails(t *testing.T) {
	t.Parallel()

	shared := newSharedSession(&Config{MaximumQueueSize: 1}, nil)
	shared.begin(session.Terms{Version: V5, MaximumPacketSize: 3})
	require.ErrorIs(t, shared.handle(&packet.PubRec{PacketID: 1}), ErrTooLarge)
	assert.Len(t, shared.wake, 1)

	batch, err := shared.next([]byte("before"))
	require.ErrorIs(t, err, ErrTooLarge)
	assert.Equal(t, "before", string(batch))
}

// lasting returns the configuration of a client whose session outlives the connection by a minute. It
// connects again at once.
func lasting(config Config) Config {
	config.SessionExpiry = time.Minute
	config.Retry = func(int, error) (time.Duration, bool) { return 0, true }

	return config
}

// again returns the broker that the client connects to next. It sends the answer once the client has asked for the
// session.
func again(t *testing.T, network *wire.Network, version Version, answer []byte) *wire.Broker {
	t.Helper()

	broker := network.Accept()
	broker.Expect(connectTo(version, "c"))
	broker.Send(answer)

	return broker
}

// TestSessionGoesOn proves that a session goes on over a new connection [MQTT-3.1.2-23]. A message that was not
// acknowledged is sent again with its packet identifier [MQTT-4.4.0-1], and its call gets the answer. The client
// does not ask for the subscriptions again. In 3.1.1 these are [MQTT-3.1.2-4] and [MQTT-4.4.0-1].
func TestSessionGoesOn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		first, repeated []byte
		version         Version
	}{
		{published(0x32, "t", 2, "p"), published(0x3A, "t", 2, "p"), V5},
		{message311(0x32, "t", 2, "p"), message311(0x3A, "t", 2, "p"), V311},
	}

	for _, test := range tests {
		t.Run(test.version.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, result := connecting(t, lasting(Config{
					Version: test.version, Handler: HandlerFunc(ignore),
				}))

				broker := again(t, network, test.version, acceptedIn(test.version))
				require.NoError(t, <-result)

				_, result = subscribing(func() ([]Result, error) {
					return client.Subscribe(t.Context(), Subscription{Filter: "s"})
				})

				broker.Receive()

				if test.version == V5 {
					broker.Send(wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0}))
				} else {
					broker.Send(wire.Packet(0x90, wire.U16(1), []byte{0}))
				}

				require.NoError(t, <-result)

				result = publishing(t.Context(), client, Message{Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce})

				broker.Expect(test.first)
				broker.Close()

				broker = again(t, network, test.version, resumedIn(test.version))
				broker.Expect(test.repeated)
				broker.Send([]byte{0x40, 2, 0, 2})
				require.NoError(t, <-result)

				connection, _ := client.Connection()
				assert.True(t, connection.SessionPresent)
			})
		})
	}
}

// TestSessionIsLost proves that the client does not send a message again when the broker has lost the session,
// and that it asks for the subscriptions again.
func TestSessionIsLost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, network, result := connecting(t, lasting(Config{Handler: HandlerFunc(ignore)}))
		broker := accept(t, network, result, accepted)

		_, result = subscribing(func() ([]Result, error) {
			return client.Subscribe(t.Context(), Subscription{Filter: "s"})
		})
		request := broker.Receive()
		broker.Send(wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0}))
		require.NoError(t, <-result)

		result = publishing(t.Context(), client, Message{Topic: "t", QoS: AtLeastOnce})

		broker.Receive()
		broker.Close()

		broker = again(t, network, V5, accepted)
		err := <-result
		require.ErrorIs(t, err, ErrSessionLost)
		require.ErrorIs(t, err, ErrUnconfirmed)

		// Only the packet identifier can differ.
		renewed := broker.Receive()
		assert.Equal(t, request[4:], renewed[4:])
	})
}

// TestSessionAfterALostAnswer proves that the client renews its subscriptions when the answer to a CONNECT packet got
// lost. The broker can have made a new session then, and resumes that one the next time.
func TestSessionAfterALostAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, network, result := connecting(t, lasting(Config{Handler: HandlerFunc(ignore)}))
		broker := accept(t, network, result, accepted)

		_, result = subscribing(func() ([]Result, error) {
			return client.Subscribe(t.Context(), Subscription{Filter: "s"})
		})
		broker.Receive()
		broker.Send(wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0}))
		require.NoError(t, <-result)
		broker.Close()

		// A refusal leaves the session as it was.
		again(t, network, V5, serverBusy).ExpectClose()

		broker = again(t, network, V5, resumed)
		synctest.Wait()
		broker.Close()

		broker = network.Accept()
		broker.Receive()
		broker.Close()

		broker = again(t, network, V5, resumed)
		broker.Expect(wire.Packet(0x82, wire.U16(2), wire.Properties(), wire.Data("s"), []byte{0x10}))
	})
}

// TestSessionEndsWithTheConnection proves that a message fails with the connection when the session does, also
// when it is the broker that does not keep it. The next connection has a clean start then [MQTT-3.1.2-4], in
// 3.1.1 [MQTT-3.1.2-6].
func TestSessionEndsWithTheConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		request, answer []byte
		expiry          time.Duration
		version         Version
	}{
		{"5.0", connect(60, "c"), accepted, 0, V5},
		{"3.1.1", connect311(60, "c"), accepted311, 0, V311},
		{"broker", connectTo(V5, "c"), acceptedWith(sessionExpiry(0)), time.Minute, V5},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				config := lasting(Config{Version: test.version})
				config.SessionExpiry = test.expiry
				client, network, result := connecting(t, config)

				broker := network.Accept()
				broker.Expect(test.request)
				broker.Send(test.answer)
				require.NoError(t, <-result)

				result = publishing(t.Context(), client, Message{Topic: "t", QoS: AtLeastOnce})

				broker.Receive()
				broker.Close()

				err := <-result
				require.ErrorIs(t, err, ErrUnconfirmed)
				require.ErrorIs(t, err, ErrConnectionLost)
				network.Accept().Expect(test.request)
			})
		})
	}
}

// TestNotify proves that a signal is kept and that a second one does not block.
func TestNotify(t *testing.T) {
	t.Parallel()

	signal := make(chan struct{}, 1)

	notify(signal)
	notify(signal)
	assert.Len(t, signal, 1)
}
