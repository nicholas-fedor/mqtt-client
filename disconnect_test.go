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

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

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
		client := clientFor(t, wire.NewNetwork(t), Config{})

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

// TestClientDisconnectDoesNotWaitForever proves that Disconnect ends with its context while an attempt
// to connect does not end.
func TestClientDisconnectDoesNotWaitForever(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, wire.NewNetwork(t), Config{})
		_, err := client.claim(t.Context())
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.Disconnect(ctx), context.DeadlineExceeded)
		client.rest()
	})
}

// TestClientDisconnectWithWillDuringAWrite proves that a write that DisconnectWithWill cuts short in
// 3.1.1 is not an error, since there is no DISCONNECT packet that could be lost.
func TestClientDisconnectWithWillDuringAWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{Version: V311}, accepted311)

		// The broker reads nothing, so the write does not end.
		_, err := client.PublishAsync(t.Context(), Message{Topic: "t"})
		require.NoError(t, err)
		synctest.Wait()
		require.NoError(t, client.DisconnectWithWill(t.Context()))
	})
}

// forget is the DISCONNECT packet that ends the session at once.
var forget = wire.Packet(0xE0, []byte{0}, wire.Properties(sessionExpiry(0)))

// ending returns the result of a call of EndSession.
func ending(t *testing.T, client *Client) <-chan error {
	t.Helper()

	return start(func() error { return client.EndSession(t.Context()) })
}

// visit lets the client connect with a clean start and without its will, and leave again.
func visit(t *testing.T, network *wire.Network, version Version) {
	t.Helper()

	request := connect(60, "c")
	if version == V311 {
		request = connect311(60, "c")
	}

	broker := network.Accept()
	broker.Expect(request)
	broker.Send(acceptedIn(version))
	broker.Expect(normalEnd)
	broker.Close()
}

// TestEndSession proves that the broker and the store forget the session. In 5.0 the DISCONNECT packet does it,
// and in 3.1.1 it takes another connection.
func TestEndSession(t *testing.T) {
	t.Parallel()

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store := new(memory)
				client, network, result := connecting(t, lasting(Config{
					Version: version, Store: store, Will: &Will{Topic: "w"},
				}))
				broker := accept(t, network, result, acceptedIn(version))

				_, err := client.PublishAsync(t.Context(), Message{Topic: "t", QoS: AtLeastOnce})
				require.NoError(t, err)
				broker.Receive()
				assert.Len(t, store.keys(), 2)

				result = ending(t, client)

				if version == V5 {
					broker.Expect(forget)
					broker.Close()
				} else {
					broker.Expect(normalEnd)
					broker.Close()
					visit(t, network, version)
				}

				require.NoError(t, <-result)
				assert.Empty(t, store.keys())
				require.NoError(t, client.Err())
			})
		})
	}
}

// TestEndSessionWithoutAConnection proves that a client without a connection opens one to end the session, also
// after it has stopped.
func TestEndSessionWithoutAConnection(t *testing.T) {
	t.Parallel()

	t.Run("never connected", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			store := unanswered(t)
			network := wire.NewNetwork(t)
			client := clientFor(t, network, lasting(Config{Store: store}))
			result := ending(t, client)

			visit(t, network, V5)
			require.NoError(t, <-result)
			assert.Empty(t, store.keys())
		})
	})

	t.Run("stopped", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			config := lasting(Config{})
			config.Retry = NoRetry
			client, network, result := connecting(t, config)

			accept(t, network, result, accepted).Close()
			<-client.Done()

			result = ending(t, client)
			visit(t, network, V5)
			require.NoError(t, <-result)
		})
	})

	t.Run("lost at that moment", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, network, result := connecting(t, lasting(Config{}))
			broker := accept(t, network, result, accepted)

			result = ending(t, client)
			synctest.Wait()
			broker.Close()
			visit(t, network, V5)
			require.NoError(t, <-result)
		})
	})
}

// TestEndSessionWithoutASession proves that there is no needless connection when there is no session.
func TestEndSessionWithoutASession(t *testing.T) {
	t.Parallel()

	t.Run("no SessionExpiry", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client := clientFor(t, wire.NewNetwork(t), Config{})
			require.NoError(t, client.EndSession(t.Context()))
		})
	})

	t.Run("no client identifier", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, err := New(lasting(Config{Address: "broker"}))
			require.NoError(t, err)
			require.NoError(t, client.EndSession(t.Context()))
		})
	})
}

// TestEndSessionFails proves that the client keeps its session when it cannot tell the broker, and that the
// call can be repeated.
func TestEndSessionFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := unanswered(t)
		network := wire.NewNetwork(t)
		client := clientFor(t, network, lasting(Config{Store: store}))

		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(errStub)
		require.ErrorIs(t, client.EndSession(ctx), errStub)

		result := ending(t, client)
		broker := network.Accept()
		broker.Receive()
		broker.Send(refusedWith(0x87))
		assertReason(t, packet.NotAuthorized, <-result)
		assert.Len(t, store.keys(), 2)

		result = ending(t, client)
		visit(t, network, V5)
		require.NoError(t, <-result)
		assert.Empty(t, store.keys())
	})
}

// TestEndSessionTwice proves that a second call waits for the first one, but not for longer than its context.
func TestEndSessionTwice(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := clientFor(t, network, lasting(Config{}))
		first := ending(t, client)
		broker := network.Accept()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.EndSession(ctx), context.DeadlineExceeded)

		second := ending(t, client)

		broker.Receive()
		broker.Send(accepted)
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-first)
		visit(t, network, V5)
		require.NoError(t, <-second)
	})
}

// TestEndSessionDuringDisconnect proves that the session also ends when another call has sent the DISCONNECT packet,
// which leaves the session at the broker.
func TestEndSessionDuringDisconnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, network, result := connecting(t, lasting(Config{}))
		broker := accept(t, network, result, accepted)
		left := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)

		result = ending(t, client)
		synctest.Wait()
		broker.Close()
		visit(t, network, V5)
		require.NoError(t, <-left)
		require.NoError(t, <-result)
	})
}

// TestDisconnectDuringEndSession proves that Disconnect does not wait for a call of EndSession that gets busy with
// the client as soon as the connection has ended.
func TestDisconnectDuringEndSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		client.mu.Lock()
		client.ending++
		client.mu.Unlock()

		left := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)
		synctest.Wait()

		busy := start(func() error { return client.await(t.Context(), client.occupy) })

		synctest.Wait()
		broker.Close()
		require.NoError(t, <-busy)
		require.NoError(t, <-left)

		client.mu.Lock()
		client.ending--
		client.mu.Unlock()
		client.rest()
	})
}

// TestEndSessionInAHandler proves that a handler can end the session with its own context, also when that takes
// another connection. The client has not stopped before the store is empty.
func TestEndSessionInAHandler(t *testing.T) {
	t.Parallel()

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var client *Client

				store := new(memory)
				ended := make(chan error, 1)
				client, network, result := connecting(t, lasting(Config{
					Version: version, Store: store,
					Handler: HandlerFunc(func(ctx context.Context, _ *Delivery) { ended <- client.EndSession(ctx) }),
				}))
				broker := accept(t, network, result, acceptedIn(version))

				if version == V5 {
					broker.Send(published(0x30, "t", 0, ""))
					broker.Expect(forget)
					broker.Close()
				} else {
					broker.Send(wire.Packet(0x30, wire.Data("t")))
					broker.Expect(normalEnd)
					broker.Close()
					visit(t, network, version)
				}

				<-client.Done()
				assert.Empty(t, store.keys())
				require.NoError(t, <-ended)
			})
		})
	}
}

// TestEndSessionGivesUp proves that EndSession ends with its context, and that the client stops all the same. The
// client keeps its session then.
func TestEndSessionGivesUp(t *testing.T) {
	t.Parallel()

	t.Run("attempt to connect", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client := clientFor(t, wire.NewNetwork(t), lasting(Config{}))
			_, err := client.claim(t.Context())
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			require.ErrorIs(t, client.EndSession(ctx), context.DeadlineExceeded)
			client.rest()
			<-client.Done()
		})
	})

	t.Run("silent broker", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			store := new(memory)
			client, network, result := connecting(t, lasting(Config{Store: store}))
			accept(t, network, result, accepted)
			synctest.Wait()

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			require.ErrorIs(t, client.EndSession(ctx), context.DeadlineExceeded)
			<-client.Done()
			assert.Equal(t, []string{"client"}, store.keys())
		})
	})
}
