// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestTransportEnds proves how the client ends a connection on which the broker breaks the protocol
// [MQTT-4.8.0-1] or sends reserved flags [MQTT-2.2.2-2]. It also proves that the client sends nothing after
// its DISCONNECT packet [MQTT-3.14.4-1] in 5.0 and [MQTT-3.14.4-2] in 3.1.1.
func TestTransportEnds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want           error
		name           string
		sent, farewell []byte
		version        Version
	}{
		{packet.ErrProtocol, "second CONNACK packet", accepted, disconnect(0x82), V5},
		{packet.ErrProtocol, "packet of a client", pingReq, disconnect(0x82), V5},
		{packet.ErrProtocol, "AUTH packet that nobody asked for", auth(0x18, "x"), disconnect(0x82), V5},
		{packet.ErrMalformed, "reserved flags [MQTT-3.14.1-1]", []byte{0xE1, 0}, disconnect(0x81), V5},
		{packet.ErrMalformed, "reserved flags [MQTT-3.15.1-1]", []byte{0xF1, 0}, disconnect(0x81), V5},
		{packet.ErrTooLarge, "packet above the limit", wire.Packet(0x30, make([]byte, 100)), disconnect(0x95), V5},
		{packet.ErrProtocol, "packet of a client in 3.1.1", pingReq, nil, V311},
		{packet.ErrProtocol, "DISCONNECT in 3.1.1", normalEnd, nil, V311},
		{packet.ErrMalformed, "reserved flags in 3.1.1", []byte{0xD1, 0}, nil, V311},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				config := Config{Version: test.version, MaximumPacketSize: 50}
				client, broker := opened(t, config, acceptedIn(test.version))

				// The broker is still sending when the client has had enough.
				broker.Send(test.sent, pingResp, pingResp)

				if test.farewell != nil {
					broker.Expect(test.farewell)
				}

				broker.ExpectClose()
				<-client.Done()
				require.ErrorIs(t, client.Err(), test.want)
				require.ErrorIs(t, client.Err(), ErrConnectionLost)
			})
		})
	}
}

// TestTransportDisconnectByTheBroker proves that the reason of the broker reaches the application, and
// that the client closes the connection without an answer [MQTT-4.13.2-1].
func TestTransportDisconnectByTheBroker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		broker.Send(wire.Packet(0xE0, []byte{0x8E}, wire.Properties(wire.Property(0x1F, wire.Data("bye")))))
		broker.ExpectClose()
		<-client.Done()
		require.EqualError(
			t,
			client.Err(),
			`client is closed: connection lost: broker ended the connection: Session taken over (0x8E): "bye"`,
		)
		assertReason(t, packet.SessionTakenOver, client.Err())
	})
}

// TestTransportLost proves that the end of the connection inside a packet is an error of its own.
func TestTransportLost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		broker.Send([]byte{0x30, 5, 0})
		broker.Close()
		<-client.Done()
		require.ErrorIs(t, client.Err(), io.ErrUnexpectedEOF)
		assert.NotContains(t, client.Err().Error(), "closed the connection")
	})
}

// TestTransportWaitsForTheBroker proves that the client waits no more than a second for a broker that does not close the
// connection after the DISCONNECT packet.
func TestTransportWaitsForTheBroker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		begin := time.Now()
		result := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)
		require.NoError(t, <-result)
		assert.Equal(t, time.Second, time.Since(begin))
	})
}

// TestTransportKeepsTheFarewell proves that what happens after Disconnect does not close the connection
// before the broker has the DISCONNECT packet, also in 3.1.1, which has no packet for an error.
func TestTransportKeepsTheFarewell(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		next func(ctx context.Context, client *Client, broker *wire.Broker)
	}{
		{"broker breaks the protocol", func(_ context.Context, _ *Client, broker *wire.Broker) { broker.Send(pingReq) }},
		{
			"DisconnectWithWill",
			func(ctx context.Context, client *Client, _ *wire.Broker) {
				start(func() error { return client.DisconnectWithWill(ctx) })
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{Version: V311}, accepted311)
				result := start(func() error { return client.Disconnect(t.Context()) })

				synctest.Wait()
				test.next(t.Context(), client, broker)
				synctest.Wait()
				broker.Expect(normalEnd)
				broker.Close()
				require.NoError(t, <-result)
			})
		})
	}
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
		"silent":  {failed, nil, time.Second},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker, conn := fragile(t, Config{}, accepted)
				breakWrite(t, client, conn)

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
		client, _, conn := fragile(t, Config{KeepAlive: time.Minute, PingTimeout: time.Second / 2}, accepted)
		conn.deafen()

		begin := time.Now()

		<-client.Done()
		require.EqualError(t, client.Err(), "client is closed: connection lost: stub")
		assert.Equal(t, 45*time.Second+time.Second, time.Since(begin))
	})
}

// TestTransportDisconnectFails proves that Disconnect does not wait for the broker after a failed write, and that it
// reports that the broker did not get the DISCONNECT packet.
func TestTransportDisconnectFails(t *testing.T) {
	t.Parallel()

	// tests holds what makes each write fail. The first one fails before the call of Disconnect.
	tests := map[string]func(t *testing.T, client *Client, conn *fragileConn){
		"earlier write": breakWrite, "DISCONNECT packet": func(_ *testing.T, _ *Client, conn *fragileConn) { conn.deafen() },
	}

	for name, spoil := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker, conn := fragile(t, Config{}, accepted)
				spoil(t, client, conn)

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
		client, broker, conn := fragile(t, Config{Handler: handler}, accepted)
		message, err := client.PublishAsync(t.Context(), Message{Topic: "sent", QoS: AtLeastOnce})
		require.NoError(t, err)
		broker.Expect(published(0x32, "sent", 1, ""))
		breakWrite(t, client, conn)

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
		client, broker, conn := fragile(t, Config{}, accepted)
		breakWrite(t, client, conn)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second/2)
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
		client, broker, conn := fragile(t, Config{Authenticator: authenticator}, authenticated())
		breakWrite(t, client, conn)

		authenticator.calls = nil

		_, connected := client.Connection()
		assert.False(t, connected)
		require.EqualError(t, client.Reauthenticate(t.Context()), "connection lost: stub")
		assert.Empty(t, authenticator.calls)

		result := start(func() error { return client.Connect(t.Context()) })

		broker.Send(disconnect(0x8E))
		assertReason(t, packet.SessionTakenOver, <-result)
	})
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
		require.NotErrorIs(t, client.Err(), ErrRequestTooLarge)
	})
}
