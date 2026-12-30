// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
)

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
