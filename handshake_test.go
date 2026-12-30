// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// deafConn is a connection whose other side no longer reads.
//
// The client can still read what it sent before.
type deafConn struct {
	net.Conn
}

// Write fails.
func (*deafConn) Write([]byte) (int, error) {
	return 0, errStub
}

// TestConnectRefusal proves that the reason code and the words of the broker reach the caller, and that
// the client closes the connection [MQTT-4.13.2-1]. The error keeps the words as they are, and its text is on one line.
func TestConnectRefusal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, text string
		answer     []byte
		want       ReasonError
		version    Version
	}{
		{
			name: "5.0", version: V5,
			answer: wire.Packet(0x20, []byte{0, 0x9C}, wire.Properties(
				wire.Property(0x1C, wire.Data("other:1883")), wire.Property(0x1F, wire.Data("full\nnow")), wire.Pair("k", "v"),
			)),
			want: ReasonError{
				Packet: packet.TypeConnAck, Code: packet.UseAnotherServer, Reason: "full\nnow", ServerReference: "other:1883",
				UserProperties: []UserProperty{{Key: "k", Value: "v"}},
			},
			text: `broker refused the connection: Use another server (0x9C): "full\nnow", use "other:1883"`,
		},
		{
			name: "3.1.1", version: V311,
			answer: []byte{0x20, 2, 0, 4},
			want:   ReasonError{Packet: packet.TypeConnAck, Code: packet.BadUserNameOrPassword},
			text:   "broker refused the connection: Bad User Name or Password (0x86)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, result := connecting(t, Config{Version: test.version})

				broker := network.Accept()
				broker.Receive()
				broker.Send(test.answer)
				broker.ExpectClose()

				err := <-result
				require.EqualError(t, err, test.text)
				assert.Equal(t, &test.want, err)

				select {
				case <-client.Done():
					assert.Fail(t, "a refusal stops the client")
				default:
				}
			})
		})
	}
}

// TestConnectBadAnswer proves that the client closes the connection when the broker breaks the protocol
// before it accepts the client, and that it tells a 5.0 broker why.
func TestConnectBadAnswer(t *testing.T) {
	t.Parallel()

	malformed := disconnect(0x81)

	tests := []struct {
		want             error
		name             string
		answer, farewell []byte
		config           Config
	}{
		{
			packet.ErrProtocol,
			"session after a clean start [MQTT-3.2.2-4]",
			[]byte{0x20, 3, 1, 0, 0},
			disconnect(0x82),
			Config{},
		},
		{packet.ErrProtocol, "session after a clean start in 3.1.1", []byte{0x20, 2, 1, 0}, nil, Config{Version: V311}},
		{packet.ErrProtocol, "other packet", pingResp, disconnect(0x82), Config{}},
		{packet.ErrProtocol, "AUTH without an authenticator", auth(0x18, "x"), disconnect(0x82), Config{}},
		{packet.ErrMalformed, "malformed packet", []byte{0x21, 0}, malformed, Config{}},
		{packet.ErrMalformed, "malformed packet in 3.1.1", []byte{0x21, 0}, nil, Config{Version: V311}},
		{
			packet.ErrTooLarge, "packet above the limit", acceptedWith(wire.Property(0x1F, wire.Data("too long"))),
			disconnect(0x95),
			Config{MaximumPacketSize: 8},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, network, result := connecting(t, test.config)

				broker := network.Accept()
				broker.Receive()
				broker.Send(test.answer)

				if test.farewell != nil {
					broker.Expect(test.farewell)
				}

				broker.ExpectClose()
				require.ErrorIs(t, <-result, test.want)
			})
		})
	}
}

// TestConnectLost proves that the end of the connection before the answer is an error of its own. The error gives no hint
// about TLS, because the connections of a dial function can have TLS of their own.
func TestConnectLost(t *testing.T) {
	t.Parallel()

	for name, sent := range map[string][]byte{"before the answer": nil, "in the answer": {0x20, 3}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, network, result := connecting(t, Config{})

				broker := network.Accept()
				broker.Receive()

				if sent != nil {
					broker.Send(sent)
				}

				broker.Close()

				err := <-result
				require.Error(t, err)
				require.NotErrorIs(t, err, errNoAnswer)

				ended, ok := errors.AsType[*networkError](err)
				require.True(t, ok)
				assert.Equal(t, sent == nil, ended.endedUnanswered)
			})
		})
	}

	t.Run("before the CONNECT packet", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			_, network, result := connecting(t, Config{})

			network.Accept().Close()
			require.EqualError(t, <-result, "waiting for the CONNACK packet: io: read/write on closed pipe")
		})
	})
}

// TestConnectRefusedEarly proves that the client reads the answer of a broker that has read only a part of the packet.
//
// Without a refusal, the error is that of the write. A broker that stays silent holds it up for a second.
func TestConnectRefusedEarly(t *testing.T) {
	t.Parallel()

	const failed = "waiting for the CONNACK packet: stub"

	for name, test := range map[string]struct {
		text   string
		answer []byte
		wait   time.Duration
	}{
		"refused":   {"broker refused the connection: Unsupported Protocol Version (0x84)", refusedV5, 0},
		"accepted":  {failed, accepted, 0},
		"malformed": {failed, []byte{0x20, 0}, 0},
		"TLS":       {errNeedsTLS.Error(), []byte("\x15\x03\x03\x00\x02\x02\x0a"), 0},
		"silent":    {failed, nil, time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				near, far := net.Pipe()
				opening := &handshake{
					stream: newStream(&deafConn{Conn: near}, V5, 0), connect: &packet.Connect{Version: V5}, writing: order.NewTurn(),
				}

				begin := time.Now()
				result := start(func() error { return opening.run(t.Context(), pingReq) })

				if test.answer != nil {
					wire.NewBroker(t, far).Send(test.answer)
				}

				require.EqualError(t, <-result, test.text)
				assert.Equal(t, test.wait, time.Since(begin))
				assert.False(t, opening.requested)
			})
		})
	}
}

// TestConnectTLSAlertInParts proves that the client recognizes a TLS alert whose bytes do not arrive together.
func TestConnectTLSAlertInParts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, result := connecting(t, Config{})

		broker := network.Accept()
		broker.Receive()
		broker.Send([]byte("\x15"))
		time.Sleep(time.Second)
		broker.Send([]byte("\x03\x03\x00\x02\x02\x0a"))
		require.ErrorIs(t, <-result, errNeedsTLS)
	})
}

// TestConnectEndBlocked proves that a broker that does not read holds up the end of an attempt for a
// second at most.
func TestConnectEndBlocked(t *testing.T) {
	t.Parallel()

	for name, reads := range map[string]bool{"the CONNECT packet": false, "the DISCONNECT packet": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, result := connecting(t, Config{})

				broker := network.Accept()
				if reads {
					broker.Receive()
				}

				synctest.Wait()

				begin := time.Now()
				require.NoError(t, client.Disconnect(t.Context()))
				require.ErrorIs(t, <-result, ErrClosed)
				assert.Equal(t, time.Second, time.Since(begin))
				broker.ExpectClose()
			})
		})
	}
}

// TestHandshakeClosed proves that nothing follows the DISCONNECT packet.
func TestHandshakeClosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		result := start(func() error { network.Accept().ExpectClose(); return nil })

		conn, err := network.Dial(t.Context(), "", "")
		require.NoError(t, err)

		opening := &handshake{stream: newStream(conn, V5, 0), writing: order.NewTurn()}
		opening.close(normalEnd)
		require.ErrorIs(t, opening.write(t.Context(), pingReq), net.ErrClosed)
		require.NoError(t, <-result)

		ended, end := context.WithCancel(t.Context())
		end()

		require.NoError(t, opening.writing.Take(t.Context()))
		require.ErrorIs(t, opening.write(ended, pingReq), context.Canceled)
	})
}
