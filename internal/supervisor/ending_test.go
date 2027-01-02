// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSupervisorDisconnectGivesUp proves that Disconnect ends with its context, while an attempt to connect does not
// end and while the broker does not close the connection.
func TestSupervisorDisconnectGivesUp(t *testing.T) {
	t.Parallel()

	t.Run("attempt to connect", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client := newClient(t, Config{})
			_, err := client.claim(t.Context())
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			require.ErrorIs(t, client.Disconnect(ctx, packet.NormalDisconnection), context.DeadlineExceeded)
			client.rest()
		})
	})

	t.Run("silent broker", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, _ := connected(t, Config{})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)

			defer cancel()

			require.ErrorIs(t, client.Disconnect(ctx, packet.NormalDisconnection), context.DeadlineExceeded)
			require.NoError(t, client.Err())
			<-client.Stopped().Done()
		})
	})
}

// TestSupervisorDisconnectDuringEndSession proves that Disconnect does not wait for a call of EndSession that gets busy
// with the client as soon as the connection has ended.
func TestSupervisorDisconnectDuringEndSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := connected(t, Config{})

		client.mu.Lock()
		client.ending++
		client.mu.Unlock()

		left := start(func() error { return client.Disconnect(t.Context(), packet.NormalDisconnection) })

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

// TestSupervisorEndSession proves that the DISCONNECT packet ends the session in 5.0, and that it takes another
// connection when there is none.
func TestSupervisorEndSession(t *testing.T) {
	t.Parallel()

	t.Run("connected", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, broker := connected(t, Config{})
			result := start(func() error { return client.EndSession(t.Context()) })

			broker.Expect(wire.Packet(0xE0, []byte{0}, wire.Properties([]byte{0x11}, wire.U32(0))))
			broker.Close()
			require.NoError(t, <-result)
			<-client.Stopped().Done()
		})
	})

	t.Run("not connected", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client := newClient(t, Config{})
			result := start(func() error { return client.EndSession(t.Context()) })

			client.rig.visit()
			require.NoError(t, <-result)
			<-client.Stopped().Done()
		})
	})
}

// TestSupervisorEndSessionGivesUp proves that EndSession ends with its context, and that the client stops all the
// same.
func TestSupervisorEndSessionGivesUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, Config{})
		_, err := client.claim(t.Context())
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.EndSession(ctx), context.DeadlineExceeded)
		client.rest()
		<-client.Stopped().Done()
	})
}
