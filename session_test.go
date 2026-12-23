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
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSharedSessionRoom proves that calls wait for room in the queue in order, and what ends the wait.
func TestSharedSessionRoom(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		shared := newSharedSession(1, nil)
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
		shared := newSharedSession(1, nil)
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

	shared := newSharedSession(1<<20, nil)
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

	shared := newSharedSession(1, nil)
	shared.begin(session.Terms{Version: V5, MaximumPacketSize: 3})
	require.ErrorIs(t, shared.handle(&packet.PubRec{PacketID: 1}), ErrTooLarge)
	assert.Len(t, shared.wake, 1)

	batch, err := shared.next([]byte("before"))
	require.ErrorIs(t, err, ErrTooLarge)
	assert.Equal(t, "before", string(batch))
}
