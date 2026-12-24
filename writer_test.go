// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// deafened returns a client whose writes fail once it is connected, and its broker.
func deafened(t *testing.T, config Config) (*Client, *wire.Broker) {
	t.Helper()

	client, broker := opened(t, config, accepted)
	transport, err := client.current()
	require.NoError(t, err)

	synctest.Wait()

	// The writer and the alarm take the lock before they use the connection.
	transport.mu.Lock()
	defer transport.mu.Unlock()

	transport.stream.conn = &deafConn{Conn: transport.stream.conn}

	return client, broker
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
				client, broker := deafened(t, Config{})
				require.NoError(t, client.transport.send(new(packet.PingReq)))
				synctest.Wait()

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
		client, _ := deafened(t, Config{KeepAlive: time.Minute, PingTimeout: drainTime / 2})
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

	// tests tells for each write that fails whether it comes before the call of Disconnect.
	tests := map[string]bool{"earlier write": true, "DISCONNECT packet": false}

	for name, earlier := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := deafened(t, Config{})

				if earlier {
					require.NoError(t, client.transport.send(new(packet.PingReq)))
					synctest.Wait()
				}

				begin := time.Now()

				require.EqualError(t, client.Disconnect(t.Context()), "writing the DISCONNECT packet: stub")
				assert.Zero(t, time.Since(begin))
				broker.ExpectClose()
			})
		})
	}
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
		require.ErrorIs(t, client.session.handle(&packet.PubRec{PacketID: 9}), ErrTooLarge)
		broker.Expect(disconnect(0x95))
		broker.ExpectClose()
		<-client.Done()
		require.ErrorIs(t, client.Err(), ErrTooLarge)
	})
}
