// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSupervisorConnect proves that the client connects again after a lost connection, that the hooks get each
// connection and each loss in order, and that the description belongs to the open connection.
func TestSupervisorConnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, Config{})

		_, open := client.Connection()
		assert.False(t, open)

		result := start(func() error { return client.Connect(t.Context()) })
		broker := client.rig.answer(connect(packet.V5, "c"), accepted)
		require.NoError(t, <-result)

		info, open := client.Connection()
		assert.True(t, open)
		assert.Equal(t, "c", info)
		require.NoError(t, client.Connect(t.Context()), "a second call has no effect")

		broker.Close()
		synctest.Wait()

		_, open = client.Connection()
		assert.False(t, open)
		require.ErrorIs(t, client.Reauthenticate(t.Context()), link.ErrConnectionLost)

		waiting := start(func() error { return client.Connect(t.Context()) })
		broker = client.rig.answer(connect(packet.V5, "c"), accepted)
		require.NoError(t, <-waiting)

		result = start(func() error { return client.Disconnect(t.Context(), packet.NormalDisconnection) })
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
		<-client.Stopped().Done()
		require.NoError(t, client.Err())
		require.ErrorIs(t, client.Connect(t.Context()), link.ErrClosed)

		require.Len(t, client.events, 4)
		assert.Equal(t, "connected as c", client.events[0])
		assert.Contains(t, client.events[1], "lost: connection lost")
		assert.Equal(t, []string{"connected as c", "lost: <nil>"}, client.events[2:])
	})
}

// TestSupervisorConnectAgain proves that the client is free for another call after one that failed.
func TestSupervisorConnectAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, Config{})
		result := start(func() error { return client.Connect(t.Context()) })

		client.rig.answer(connect(packet.V5, "c"), refused311)
		client.rig.answer(connect(packet.V311, "c"), refused311)
		require.Error(t, <-result)
		assert.False(t, client.busy)
		require.NoError(t, client.Life().Err())

		result = start(func() error { return client.Connect(t.Context()) })
		broker := client.rig.answer(connect(packet.V5, "c"), accepted)
		require.NoError(t, <-result)

		result = start(func() error { return client.Disconnect(t.Context(), packet.NormalDisconnection) })
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestSupervisorConnectGivesUp proves that a call that waits for another one ends with its context.
func TestSupervisorConnectGivesUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, Config{})
		first, err := client.claim(t.Context())
		require.NoError(t, err)
		assert.True(t, first)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.Connect(ctx), context.DeadlineExceeded)
		client.rest()
	})
}

// TestSupervisorStops proves that the client stops with the reason of the last connection when the policy allows no
// other attempt.
func TestSupervisorStops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := connected(t, Config{Retry: func(int, error) (time.Duration, bool) { return 0, false }})

		broker.Close()
		<-client.Stopped().Done()
		require.ErrorIs(t, client.Err(), link.ErrClosed)
		require.ErrorIs(t, client.Err(), link.ErrConnectionLost)
		assert.Equal(t, client.Err(), context.Cause(client.Life()))
	})
}

// TestSupervisorLosesABorrowedConnection proves that a lost connection is temporary when it runs through another client,
// whatever has happened to that one. The client asks its retry policy, also after a takeover of the other client.
func TestSupervisorLosesABorrowedConnection(t *testing.T) {
	t.Parallel()

	for name, failure := range map[string]error{
		"failed attempt": &attemptError{err: lost(packet.TypeDisconnect, packet.NotAuthorized)},
		"taken over":     lost(packet.TypeDisconnect, packet.SessionTakenOver),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var asked []error

				require.False(t, IsTemporary(failure, inspect))

				client := newClient(t, Config{Retry: func(_ int, err error) (time.Duration, bool) {
					asked = append(asked, err)

					return 0, false
				}})
				client.rig.config.Dial = func(ctx context.Context, protocol, address string) (net.Conn, error) {
					conn, err := client.rig.network.Dial(ctx, protocol, address)
					if err != nil {
						return nil, err
					}

					return &wire.EndingConn{Conn: conn, End: failure}, nil
				}

				result := start(func() error { return client.Connect(t.Context()) })
				broker := client.rig.answer(connect(packet.V5, "c"), accepted)
				require.NoError(t, <-result)

				broker.Close()
				<-client.Stopped().Done()
				require.Len(t, asked, 1)
				require.ErrorIs(t, asked[0], failure)
				assert.True(t, IsTemporary(asked[0], inspect))
			})
		})
	}
}

// TestSupervisorUseAfterClose proves that a connection that opens after Disconnect ends in good order, so that the
// broker does not publish the will.
func TestSupervisorUseAfterClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, Config{})
		first, err := client.claim(t.Context())
		require.NoError(t, err)
		assert.True(t, first)

		opened := client.rig.reaching()
		broker := client.rig.answer(connect(packet.V5, "c"), accepted)
		result := <-opened
		require.NoError(t, result.err)

		left := start(func() error { return client.Disconnect(t.Context(), packet.NormalDisconnection) })

		synctest.Wait()

		go client.run(client.use(result.opened))

		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-left)
	})
}
