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

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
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
				client := clientFor(t, network, Config{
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

// TestClientStartAfterClose proves that a connection that opens after Disconnect ends in good order, so
// that the broker does not publish the will.
func TestClientStartAfterClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{})
		opening := make(chan *handshake)

		first, err := client.claim(t.Context())
		require.NoError(t, err)
		assert.True(t, first)

		go func() {
			opened, err := client.opener.establish(t.Context())
			assert.NoError(t, err)

			opening <- opened
		}()

		broker := network.Accept()
		broker.Receive()
		broker.Send(accepted)

		opened := <-opening
		result := start(func() error { return client.Disconnect(t.Context()) })

		synctest.Wait()

		go client.run(client.use(opened))

		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestClientConnectTwice proves that a call of Connect waits for the one before it, and that it can be
// called again after an error.
func TestClientConnectTwice(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{})
		first := start(func() error { return client.Connect(t.Context()) })
		broker := network.Accept()
		broker.Receive()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.Connect(ctx), context.DeadlineExceeded)

		second := start(func() error { return client.Connect(t.Context()) })

		broker.Send(refusedWith(0x87))
		assertReason(t, packet.NotAuthorized, <-first)

		accept(t, network, second, accepted)
	})
}

// TestClientWithoutConnection proves that a method that needs a connection tells that there is none.
func TestClientWithoutConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := new(stubAuthenticator)
		client := clientFor(t, wire.NewNetwork(t), Config{Authenticator: authenticator})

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

// TestClientConnectWhileConnected proves that Connect has no effect and allocates no memory while there is a connection,
// even after the end of its context. The test does not run in parallel, because the memory of other tests would count too.
func TestClientConnectWhileConnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{}, accepted)

		ended, end := context.WithCancel(t.Context())
		end()

		assert.Zero(t, testing.AllocsPerRun(100, func() { require.NoError(t, client.Connect(ended)) }))
	})
}

// TestClientConnectWhileTheConnectionEnds proves that Connect does not open a second connection while the
// client still waits for the broker to close the first one, and that it tells why there is no connection.
func TestClientConnectWhileTheConnectionEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		broker.Send(pingReq)
		broker.Expect(disconnect(0x82))
		synctest.Wait()

		_, connected := client.Connection()
		require.False(t, connected)

		ctx, cancel := context.WithTimeout(t.Context(), drainTime/2)
		defer cancel()

		err := client.Connect(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, packet.ErrProtocol)

		err = client.Connect(t.Context())
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, err, packet.ErrProtocol)

		<-client.Done()
		require.EqualError(t, client.Err(), err.Error())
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
		client := clientFor(t, network, Config{
			Password: password, UserProperties: user, Will: &Will{Topic: "t", Payload: payload},
		})

		password[0], payload[0], user[0].Key = 'x', 'x', "x"

		go func() { _ = client.Connect(t.Context()) }()

		network.Accept().Expect(wire.Packet(
			0x10, wire.Data("MQTT"), []byte{5, 0x46}, wire.U16(60), wire.Properties(receiveMaximum, wire.Pair("k", "v")),
			wire.Data("c"), wire.Properties(), wire.Data("t"), wire.Data("w"), wire.Data("p"),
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

// TestWithin proves that a context ends with either of the two it is made from, with the cause of that
// one, and that its release does not end the life.
func TestWithin(t *testing.T) {
	t.Parallel()

	life, finish := context.WithCancelCause(t.Context())
	call, cancel := context.WithCancelCause(t.Context())

	ctx, release := within(call, life)
	release()
	<-ctx.Done()
	require.NoError(t, life.Err())

	ctx, release = within(call, life)
	defer release()

	cancel(errStub)
	<-ctx.Done()
	require.ErrorIs(t, context.Cause(ctx), errStub)

	ctx, release = within(t.Context(), life)
	defer release()

	finish(ErrClosed)
	<-ctx.Done()
	assert.Equal(t, ErrClosed, context.Cause(ctx))
}
