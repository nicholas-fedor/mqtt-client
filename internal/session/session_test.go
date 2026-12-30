// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSessionRoom proves that calls wait for room in the queue in order, and what ends the wait.
func TestSessionRoom(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		session := New(Hooks{}, 1, nil)
		first, err := session.Publish(t.Context(), &packet.Publish{Topic: "a"})
		require.NoError(t, err, "an empty queue takes a message of any size")

		publish := func(ctx context.Context, topic string) <-chan error {
			result := start(func() error {
				_, err := session.Publish(ctx, &packet.Publish{Topic: topic})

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

		require.ErrorIs(t, session.Abandon(first, errStub).Err, errStub)
		synctest.Wait()
		require.NoError(t, <-next)
		assert.Empty(t, last)

		session.Close(errRefused)
		require.ErrorIs(t, <-last, errRefused)
	})
}

// TestSessionExpiryFromTheCall proves that the lifetime of a message goes on while its call waits
// for room.
func TestSessionExpiryFromTheCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		session := New(Hooks{}, 1, nil)
		first, err := session.Publish(t.Context(), &packet.Publish{Topic: "a"})
		require.NoError(t, err)

		result := start(func() error {
			message, failure := session.Publish(t.Context(), &packet.Publish{
				Topic: "b", Properties: &packet.Properties{MessageExpiryInterval: new(uint32(1))},
			})
			if failure != nil {
				return failure
			}

			<-message.Done()

			return message.Outcome().Err
		})

		time.Sleep(2 * time.Second)
		session.Abandon(first, errStub)
		synctest.Wait()
		session.Begin(Terms{Version: packet.V5, SendMaximum: 1})

		batch, err := session.Next(nil)
		require.NoError(t, err)
		assert.Empty(t, batch)
		require.ErrorIs(t, <-result, ErrExpired)
	})
}

// TestSessionWakes proves that the writer learns of each change that gives it something to write.
func TestSessionWakes(t *testing.T) {
	t.Parallel()

	session := New(Hooks{}, queueLimit, nil)
	_, err := session.Publish(t.Context(), &packet.Publish{Topic: "a", QoS: packet.AtLeastOnce})
	require.NoError(t, err)
	_, err = session.Publish(t.Context(), &packet.Publish{Topic: "b", QoS: packet.AtLeastOnce})
	require.NoError(t, err)
	assert.Empty(t, session.wake, "there is no connection")

	session.Begin(Terms{Version: packet.V5, SendMaximum: 1, MaximumQoS: packet.ExactlyOnce})
	assert.Len(t, session.wake, 1)
	<-session.wake

	batch, err := session.Next(nil)
	require.NoError(t, err)
	assert.NotEmpty(t, batch)
	session.Wrote()
	assert.Empty(t, session.wake, "the broker takes one message at a time")

	require.NoError(t, session.Handle(&packet.PubAck{PacketID: 1}))
	assert.Len(t, session.wake, 1)
}

// TestSessionFails proves that the writer learns of an answer that the broker does not accept.
func TestSessionFails(t *testing.T) {
	t.Parallel()

	session := New(Hooks{}, 1, nil)
	session.Begin(Terms{Version: packet.V5, MaximumPacketSize: 3})
	require.ErrorIs(t, session.Handle(&packet.PubRec{PacketID: 1}), packet.ErrTooLarge)
	assert.Len(t, session.wake, 1)

	batch, err := session.Next([]byte("before"))
	require.ErrorIs(t, err, packet.ErrTooLarge)
	assert.Equal(t, "before", string(batch))
}

// TestSessionWake proves that the writer can be woken for something that is not in the session.
func TestSessionWake(t *testing.T) {
	t.Parallel()

	session := New(Hooks{}, 1, nil)
	session.Wake()
	assert.Len(t, session.Woken(), 1)
}

// TestNotify proves that a signal is kept and that a second one does not block.
func TestNotify(t *testing.T) {
	t.Parallel()

	signal := make(chan struct{}, 1)

	notify(signal)
	notify(signal)
	assert.Len(t, signal, 1)
}
