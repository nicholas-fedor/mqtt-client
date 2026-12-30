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

// deafen makes every later write of a connected client fail.
func deafen(t *testing.T, client *Client) {
	t.Helper()

	line, err := client.current()
	require.NoError(t, err)

	transport := line.transport

	synctest.Wait()

	// The writer and the alarm take the lock before they use the connection.
	transport.mu.Lock()
	defer transport.mu.Unlock()

	transport.stream.conn = &deafConn{Conn: transport.stream.conn}
}

// breakWrite makes a connected client write a packet, which fails.
func breakWrite(t *testing.T, client *Client) {
	t.Helper()

	deafen(t, client)
	require.NoError(t, client.line.transport.send(new(packet.PingReq)))
	synctest.Wait()
}

// TestTransportWriteFails proves that the client still reads the reason of the broker when a write fails.
//
// Without a reason, the error is that of the write. A broker that stays silent holds it up for a second.
func TestTransportWriteFails(t *testing.T) {
	t.Parallel()

	const failed = "client is closed: connection lost: stub"

	// tests holds what the broker does after the failed write, and what the client makes of it.
	tests := map[string]struct {
		// text is the error of the client.
		text string
		// last holds the packets that the broker sends before it closes the connection.
		last [][]byte
		// wait is how long the client waits for a broker that does neither. It is 0 for the others.
		wait time.Duration
	}{
		"taken over": {
			"client is closed: connection lost: broker ended the connection: Session taken over (0x8E)",
			[][]byte{pingResp, disconnect(0x8E)},
			0,
		},
		"broken protocol": {
			"client is closed: connection lost: protocol error: unexpected PINGREQ packet", [][]byte{pingReq}, 0,
		},
		"malformed packet": {
			"client is closed: connection lost: malformed packet: reserved flags are set in PINGRESP",
			[][]byte{{0xD1, 0}},
			0,
		},
		"cut off": {failed, [][]byte{{0x30, 5, 0}}, 0},
		"closed":  {failed, nil, 0},
		"silent":  {failed, nil, drainTime},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{}, accepted)
				breakWrite(t, client)

				begin := time.Now()

				if test.wait == 0 {
					broker.Send(test.last...)
					broker.Close()
				}

				<-client.Done()
				require.EqualError(t, client.Err(), test.text)
				assert.Equal(t, test.wait, time.Since(begin))
			})
		})
	}
}

// TestTransportPingFails proves that the keep alive does not end the connection after a failed write, even when the
// broker has less than a second to react to a PINGREQ packet.
func TestTransportPingFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{KeepAlive: time.Minute, PingTimeout: drainTime / 2}, accepted)
		deafen(t, client)

		begin := time.Now()

		<-client.Done()
		require.EqualError(t, client.Err(), "client is closed: connection lost: stub")
		assert.Equal(t, 45*time.Second+drainTime, time.Since(begin))
	})
}

// TestTransportDisconnectFails proves that Disconnect does not wait for the broker after a failed write, and that it
// reports that the broker did not get the DISCONNECT packet.
func TestTransportDisconnectFails(t *testing.T) {
	t.Parallel()

	// tests holds what makes each write fail. The first one fails before the call of Disconnect.
	tests := map[string]func(t *testing.T, client *Client){"earlier write": breakWrite, "DISCONNECT packet": deafen}

	for name, spoil := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{}, accepted)
				spoil(t, client)

				begin := time.Now()

				require.EqualError(t, client.Disconnect(t.Context()), "writing the DISCONNECT packet: stub")
				assert.Zero(t, time.Since(begin))
				broker.ExpectClose()
			})
		})
	}
}

// TestTransportWriteFailsWithAMessage proves that the handler gets no message after a failed write, since the client
// could not acknowledge it. What the broker confirms still counts.
func TestTransportWriteFailsWithAMessage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		handler, topics := handling(t, 0)
		client, broker := opened(t, Config{Handler: handler}, accepted)
		message, err := client.PublishAsync(t.Context(), Message{Topic: "sent", QoS: AtLeastOnce})
		require.NoError(t, err)
		broker.Expect(published(0x32, "sent", 1, ""))
		breakWrite(t, client)

		broker.Send(
			published(0x30, "a", 0, ""), published(0x32, "b", 1, ""), published(0x34, "c", 2, ""),
			wire.Packet(0x40, wire.U16(1)), disconnect(0x8E),
		)
		broker.Close()
		<-client.Done()
		assertReason(t, packet.SessionTakenOver, client.Err())
		assert.Empty(t, topics())
		assert.Zero(t, client.Dropped())

		_, err = message.Wait(t.Context())
		require.NoError(t, err)
	})
}

// TestTransportWriteFailsWithADeadline proves that a call that ends after a failed write tells why there is no connection.
// Once the reason of the broker is known, it takes the place of the failed write.
func TestTransportWriteFailsWithADeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		breakWrite(t, client)

		ctx, cancel := context.WithTimeout(t.Context(), drainTime/2)
		defer cancel()

		_, err := client.Publish(ctx, Message{Topic: "a"})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "connection lost: stub")

		broker.Send(disconnect(0x8E))
		<-client.Done()
		assertReason(t, packet.SessionTakenOver, client.session.Lapse(ctx))
	})
}

// TestTransportWriteFailsForCalls proves that the client has no open connection after a failed write, while it still
// waits for the reason of the broker.
func TestTransportWriteFailsForCalls(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := new(stubAuthenticator)
		client, broker := opened(t, Config{Authenticator: authenticator}, authenticated())
		breakWrite(t, client)

		authenticator.calls = nil

		_, connected := client.Connection()
		assert.False(t, connected)
		require.EqualError(t, client.Reauthenticate(t.Context()), "connection lost: stub")
		assert.Empty(t, authenticator.calls)
		require.EqualError(t, client.line.transport.send(new(packet.PingReq)), "connection lost: stub")

		result := start(func() error { return client.Connect(t.Context()) })

		broker.Send(disconnect(0x8E))
		assertReason(t, packet.SessionTakenOver, <-result)
	})
}

// TestSpare proves that a large packet does not hold its memory while the connection is idle.
func TestSpare(t *testing.T) {
	t.Parallel()

	assert.Nil(t, spare(make([]byte, spareSize+1)))

	kept := spare(make([]byte, spareSize))
	assert.Empty(t, kept)
	assert.Equal(t, spareSize, cap(kept))
}

// TestTransportLastBatch proves that Disconnect still sends the acknowledgements that wait, but no message.
func TestTransportLastBatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		// The writer waits until the broker reads the first message.
		_, err := client.PublishAsync(t.Context(), Message{Topic: "a"})
		require.NoError(t, err)
		synctest.Wait()

		unsent, err := client.PublishAsync(t.Context(), Message{Topic: "b"})
		require.NoError(t, err)
		broker.Send(wire.Packet(0x50, wire.U16(9)))
		synctest.Wait()

		result := start(func() error { return client.Disconnect(t.Context()) })

		synctest.Wait()

		broker.Expect(published(0x30, "a", 0, ""), wire.Packet(0x62, wire.U16(9), []byte{0x92}), normalEnd)
		broker.Close()
		require.NoError(t, <-result)

		_, err = unsent.Wait(t.Context())
		require.ErrorIs(t, err, ErrClosed)
		require.NotErrorIs(t, err, ErrUnconfirmed)
	})
}

// TestTransportEndsWithTheSession proves that the connection ends when the session has an answer that the
// broker does not accept.
func TestTransportEndsWithTheSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, acceptedWith(wire.Property(0x27, wire.U32(3))))

		// The writer finds the problem, since this does not come from the reader.
		synctest.Wait()
		require.ErrorIs(t, client.session.Handle(&packet.PubRec{PacketID: 9}), ErrTooLarge)
		broker.Expect(disconnect(0x95))
		broker.ExpectClose()
		<-client.Done()
		require.ErrorIs(t, client.Err(), ErrTooLarge)
	})
}
