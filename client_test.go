// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestClientConnectAndDisconnect proves the order of the first and the last packet in both versions
// [MQTT-3.1.0-1], and that the client closes the connection after a DISCONNECT packet [MQTT-3.14.4-2] in
// 5.0 and [MQTT-3.14.4-1] in 3.1.1.
func TestClientConnectAndDisconnect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                      string
		request, answer, farewell []byte
		disconnect                func(*Client, context.Context) error
		version                   Version
	}{
		{"5.0", connect(60, "c"), accepted, normalEnd, (*Client).Disconnect, V5},
		{"3.1.1", connect311(60, "c"), accepted311, normalEnd, (*Client).Disconnect, V311},
		{"5.0 with the will", connect(60, "c"), accepted, disconnect(4), (*Client).DisconnectWithWill, V5},
		{"3.1.1 with the will", connect311(60, "c"), accepted311, nil, (*Client).DisconnectWithWill, V311},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var events []string

				network := wire.NewNetwork(t)
				client := newClient(t, network, Config{
					Version: test.version,
					OnConnect: func(connection Connection) {
						events = append(events, "connected with "+connection.Version.String())
					},
					OnDisconnect: func(reason error) {
						events = append(events, fmt.Sprintf("disconnected: %v", reason))
					},
				})

				_, connected := client.Connection()
				assert.False(t, connected)

				result := start(func() error { return client.Connect(t.Context()) })
				broker := network.Accept()
				broker.Expect(test.request)
				broker.Send(test.answer)
				require.NoError(t, <-result)

				connection, connected := client.Connection()
				assert.True(t, connected)
				assert.Equal(t, test.version, connection.Version)
				require.NoError(t, client.Connect(t.Context()), "a second call has no effect")

				result = start(func() error { return test.disconnect(client, t.Context()) })

				if test.farewell != nil {
					broker.Expect(test.farewell)
				}

				broker.ExpectClose()
				require.NoError(t, <-result)
				<-client.Done()
				require.NoError(t, client.Err())

				synctest.Wait()
				assert.Equal(t, []string{"connected with " + test.version.String(), "disconnected: <nil>"}, events)

				_, connected = client.Connection()
				assert.False(t, connected)
				require.ErrorIs(t, client.Connect(t.Context()), ErrClosed)
				require.NoError(t, client.Disconnect(t.Context()))
			})
		})
	}
}

// TestClientDisconnectWaitsForTheBroker proves that the client leaves it to the broker to close the
// connection, but not for longer than a second.
func TestClientDisconnectWaitsForTheBroker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		begin := time.Now()
		result := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)
		time.Sleep(time.Second / 2)
		broker.Close()
		require.NoError(t, <-result)
		assert.Equal(t, time.Second/2, time.Since(begin))
	})
}

// TestClientDisconnectGivesUp proves that Disconnect ends with its context, and without one after the
// time that the broker has to react.
func TestClientDisconnectGivesUp(t *testing.T) {
	t.Parallel()

	t.Run("context", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, _ := opened(t, Config{}, accepted)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)

			defer cancel()

			err := client.Disconnect(ctx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NoError(t, client.Err())
		})
	})

	t.Run("silent broker", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, _ := opened(t, Config{PingTimeout: 3 * time.Second}, accepted)
			begin := time.Now()

			require.ErrorContains(t, client.Disconnect(t.Context()), "DISCONNECT")
			assert.Equal(t, 3*time.Second, time.Since(begin))
		})
	})
}

// TestClientDisconnectBeforeConnect proves that a client can be closed without a connection.
func TestClientDisconnectBeforeConnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, wire.NewNetwork(t), Config{})

		require.NoError(t, client.Disconnect(t.Context()))
		<-client.Done()
		require.NoError(t, client.Err())
		require.ErrorIs(t, client.Connect(t.Context()), ErrClosed)
	})
}

// TestClientDisconnectDuringConnect proves that Disconnect ends an attempt to connect. The broker can
// have accepted the client already and must not publish the will then.
func TestClientDisconnectDuringConnect(t *testing.T) {
	t.Parallel()

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, result := connecting(t, Config{Version: version})

				broker := network.Accept()
				broker.Receive()

				ended := start(func() error { return client.Disconnect(t.Context()) })
				broker.Expect(normalEnd)
				broker.ExpectClose()
				require.NoError(t, <-ended)
				require.ErrorIs(t, <-result, ErrClosed)
			})
		})
	}
}

// TestClientStartAfterClose proves that a connection that opens after Disconnect ends in good order, so
// that the broker does not publish the will.
func TestClientStartAfterClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := newClient(t, network, Config{})
		opening := make(chan *transport)

		require.NoError(t, client.begin())

		go func() {
			transport, err := client.establish(t.Context())
			assert.NoError(t, err)

			opening <- transport
		}()

		broker := network.Accept()
		broker.Receive()
		broker.Send(accepted)

		transport := <-opening
		result := start(func() error { return client.Disconnect(t.Context()) })

		synctest.Wait()
		require.ErrorIs(t, client.start(transport), ErrClosed)
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestClientDisconnectDoesNotWaitForever proves that Disconnect ends with its context while an attempt
// to connect does not end.
func TestClientDisconnectDoesNotWaitForever(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, wire.NewNetwork(t), Config{})
		require.NoError(t, client.begin())

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.Disconnect(ctx), context.DeadlineExceeded)
		client.rest()
	})
}

// TestClientConnectTwice proves that a call of Connect waits for the one before it, and that it can be
// called again after an error.
func TestClientConnectTwice(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := newClient(t, network, Config{})
		first := start(func() error { return client.Connect(t.Context()) })
		broker := network.Accept()
		broker.Receive()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.Connect(ctx), context.DeadlineExceeded)

		second := start(func() error { return client.Connect(t.Context()) })

		broker.Send(wire.Packet(0x20, []byte{0, 0x87}, wire.Properties()))
		assertReason(t, packet.NotAuthorized, <-first)

		broker = network.Accept()
		broker.Receive()
		broker.Send(accepted)
		require.NoError(t, <-second)
	})
}

// TestClientWithoutConnection proves that a method that needs a connection tells that there is none.
func TestClientWithoutConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := new(stubAuthenticator)
		client := newClient(t, wire.NewNetwork(t), Config{Authenticator: authenticator})

		require.ErrorIs(t, client.Reauthenticate(t.Context()), ErrConnectionLost)
		assert.Empty(t, authenticator.calls)
	})
}

// TestClientStops proves that a lost connection stops the client and that every method tells why.
func TestClientStops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reason error

		client, broker := opened(t, Config{OnDisconnect: func(err error) { reason = err }}, accepted)

		broker.Close()
		<-client.Done()
		synctest.Wait()

		require.ErrorIs(t, client.Err(), ErrConnectionLost)
		require.ErrorIs(t, client.Err(), errHungUp)
		require.ErrorIs(t, client.Err(), reason)

		err := client.Connect(t.Context())
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, err, ErrConnectionLost)
		require.NoError(t, client.Disconnect(t.Context()))
	})
}

// TestClientConnectWhileTheConnectionEnds proves that Connect does not open a second connection while the
// client still waits for the broker to close the first one, and that it tells why the client stops.
func TestClientConnectWhileTheConnectionEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		broker.Send(pingReq)
		broker.Expect(disconnect(0x82))
		synctest.Wait()

		_, connected := client.Connection()
		require.False(t, connected)

		err := client.Connect(t.Context())
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, err, packet.ErrProtocol)

		<-client.Done()
		require.EqualError(t, client.Err(), err.Error())
	})
}

// TestClientDisconnectWithWillDuringAWrite proves that a write that DisconnectWithWill cuts short in
// 3.1.1 is not an error, since there is no DISCONNECT packet that could be lost.
func TestClientDisconnectWithWillDuringAWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{Version: V311}, accepted311)

		require.NoError(t, client.transport.send(new(packet.PingReq)))
		synctest.Wait()
		require.NoError(t, client.DisconnectWithWill(t.Context()))
	})
}

// TestNewKeepsNoReference proves that the caller can use the memory of the configuration again.
func TestNewKeepsNoReference(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		password := []byte("p")
		payload := []byte("w")
		user := []UserProperty{{Key: "k", Value: "v"}}
		network := wire.NewNetwork(t)
		client := newClient(t, network, Config{
			Password: password, UserProperties: user, Will: &Will{Topic: "t", Payload: payload},
		})

		password[0], payload[0], user[0].Key = 'x', 'x', "x"

		go func() { _ = client.Connect(t.Context()) }()

		network.Accept().Expect(wire.Packet(
			0x10, wire.Data("MQTT"), []byte{5, 0x46}, wire.U16(60), wire.Properties(wire.Pair("k", "v")), wire.Data("c"),
			wire.Properties(), wire.Data("t"), wire.Data("w"), wire.Data("p"),
		))
	})
}

// TestNewHidesThePassword proves that printing a client does not show the password.
func TestNewHidesThePassword(t *testing.T) {
	t.Parallel()

	client, err := New(Config{Address: "broker", Password: []byte("hunter2")})
	require.NoError(t, err)

	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		text := fmt.Sprintf(format, client)
		assert.NotContains(t, text, "hunter2")
		assert.NotContains(t, text, fmt.Sprintf("%v", []byte("hunter2"))[1:15])
	}
}
