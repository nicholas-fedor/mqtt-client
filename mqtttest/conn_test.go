// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestConnReceived proves that a test finds the packets of a client by their type, and that the broker has a packet
// before it answers it.
func TestConnReceived(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := NewBroker(t)
		first := &packet.Publish{Topic: "a", Payload: []byte("1"), QoS: packet.AtLeastOnce, PacketID: 1}
		second := &packet.Publish{Topic: "b", Payload: []byte("2"), QoS: packet.AtLeastOnce, PacketID: 2}

		client := join(t, broker, packet.V5).login()
		conn := broker.Conns()[0]

		client.send(first)
		client.expect(&packet.PubAck{PacketID: 1})
		assert.Equal(t, []*packet.Publish{first}, conn.Received[*packet.Publish]())

		client.send(second)
		client.expect(&packet.PubAck{PacketID: 2})
		assert.Equal(t, []*packet.Publish{first, second}, conn.Received[*packet.Publish]())
		assert.Len(t, conn.Received[packet.Packet](), 3)
		assert.Empty(t, conn.Received[*packet.Disconnect]())
	})
}

// TestConnSend proves that packets go out in order, and that the broker does not wait for a client that does not read.
func TestConnSend(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := NewBroker(t)
		client := join(t, broker, packet.V5).login()
		conn := broker.Conns()[0]
		first := &packet.Publish{Topic: "a", Payload: make([]byte, 1<<20)}
		second := &packet.Publish{Topic: "b", Payload: []byte{}}

		conn.Send(first, second)
		conn.Send(first)
		client.send(&packet.PingReq{})

		client.expect(first)
		client.expect(second)
		client.expect(first)
		client.expect(&packet.PingResp{})
	})
}

// TestConnEnds proves that the connection ends after the last packet that the protocol allows, or when the test loses
// it. The client gets what was sent before, and then no answer.
func TestConnEnds(t *testing.T) {
	t.Parallel()

	refusal := &packet.ConnAck{ReasonCode: packet.NotAuthorized}
	farewell := &packet.Disconnect{ReasonCode: packet.ServerShuttingDown}

	// Each case has a function that ends the connection, and the packets that the client gets.
	for name, test := range map[string]struct {
		// end ends the connection.
		end func(conn *Conn)
		// want holds the packets.
		want []packet.Packet
	}{
		"refusal": {func(conn *Conn) { conn.Send(refusal) }, []packet.Packet{refusal}},
		"farewell": {func(conn *Conn) {
			conn.Send(&packet.ConnAck{}, farewell)
		}, []packet.Packet{&packet.ConnAck{}, farewell}},
		"loss": {func(conn *Conn) {
			conn.Send(&packet.ConnAck{})
			conn.Close()
		}, []packet.Packet{&packet.ConnAck{}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker := NewBroker(t)
				calls := 0
				broker.Answer = func(conn *Conn, _ packet.Packet) {
					calls++

					test.end(conn)
					conn.Send(&packet.PingResp{})
				}

				client := join(t, broker, packet.V5)
				client.open()
				client.send(&packet.PingReq{})

				for _, want := range test.want {
					client.expect(want)
				}

				client.expectEnd()

				conn := broker.Conns()[0]
				<-conn.Done()
				assert.Equal(t, 1, calls)
				assert.Len(t, conn.Received[*packet.PingReq](), 1)
			})
		})
	}
}

// TestConnDone proves that the broker has all packets of a client once it is done with it, and closes the connection
// after the DISCONNECT packet.
func TestConnDone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := NewBroker(t)
		client := join(t, broker, packet.V5).login()
		conn := broker.Conns()[0]

		synctest.Wait()

		select {
		case <-conn.Done():
			assert.Fail(t, "the broker is done with a client that is still there")
		default:
		}

		client.send(&packet.Publish{Topic: "a"})
		client.send(&packet.Disconnect{})
		<-conn.Done()
		assert.Len(t, conn.Received[*packet.Publish](), 1)
		assert.Len(t, conn.Received[*packet.Disconnect](), 1)
		client.expectEnd()
	})
}

// TestConnHandshake proves that the log of the test tells why the handshake of TLS has failed. The end of the test's
// context is no reason, because a cleanup function can still connect.
func TestConnHandshake(t *testing.T) {
	t.Parallel()

	// Each case has the time at which the client connects.
	for name, when := range map[string]func(t *testing.T, connect func()){
		"in the test": func(_ *testing.T, connect func()) { connect() },
		"in a cleanup function": func(t *testing.T, connect func()) {
			t.Helper()
			t.Cleanup(connect)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				notes := record(t)
				broker := NewBroker(notes)
				broker.TLS = new(tls.Config)

				when(t, func() {
					client := tls.Client(join(t, broker, packet.V5).conn, &tls.Config{ServerName: "example.com"})
					require.Error(t, client.HandshakeContext(context.WithoutCancel(t.Context())))
					synctest.Wait()
					require.Len(t, notes.logs, 1)
					assert.Contains(t, notes.logs[0], "no certificates configured")
					assert.Empty(t, notes.noted())
				})
			})
		})
	}
}

// TestConnMistake proves that a client that breaks a rule does not wait in its next write, although an answer to it is
// still on its way.
func TestConnMistake(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		notes := record(t)
		client := join(t, NewBroker(notes), packet.V5)

		client.open()
		client.open()
		client.send(&packet.PingReq{})
		client.expect(&packet.ConnAck{})
		client.expectEnd()
		assert.Len(t, notes.noted(), 1)
	})
}

// TestConnRefuses proves that the broker itself reports and refuses a client whose CONNECT packet breaks a rule. The
// packet package reads these packets, but does not write them.
func TestConnRefuses(t *testing.T) {
	t.Parallel()

	name, none, id := wire.Data("MQTT"), wire.U16(0), wire.Data("id")
	reply := wire.Properties(wire.Property(0x08, wire.Data("reply/#")))
	lasting := wire.Packet(0x10, name, []byte{4, 0}, none, wire.Data(""))
	will := wire.Packet(0x10, name, []byte{5, 0x06}, none, wire.Properties(), id, reply, wire.Data("a"), wire.Data(""))

	// Each case has a CONNECT packet and the reason code of the refusal. A broker of the other version refuses the
	// version, but still reports the mistake.
	for name, test := range map[string]struct {
		// sent is the packet.
		sent []byte
		// code is the reason code.
		code packet.ReasonCode
		// version is the version of the packet.
		version packet.Version
		// only is the version of the broker, or 0 for both.
		only packet.Version
	}{
		"lasting session without an identifier [MQTT-3.1.3-7, MQTT-3.1.3-8]": {
			lasting, packet.ClientIdentifierNotValid, packet.V311, 0,
		},
		"lasting session without an identifier, broker of 5.0": {
			lasting, packet.UnsupportedProtocolVersion, packet.V311, packet.V5,
		},
		"will with a wildcard in its Response Topic [MQTT-3.3.2-14]": {
			will, packet.MalformedPacket, packet.V5, 0,
		},
		"will with a wildcard in its Response Topic, broker of 3.1.1": {
			will, packet.UnsupportedProtocolVersion, packet.V5, packet.V311,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				notes := record(t)
				broker := NewBroker(notes)
				broker.Version = test.only
				broker.Answer = func(*Conn, packet.Packet) { assert.Fail(t, "the test has to answer the client") }

				client := join(t, broker, test.version)
				_, err := client.conn.Write(test.sent)
				require.NoError(t, err)
				client.expect(&packet.ConnAck{ReasonCode: test.code})
				client.expectEnd()
				assert.Len(t, notes.noted(), 1)
				assert.Empty(t, broker.Conns())
			})
		})
	}
}

// TestConnRefused proves that a client of 5.0 can send more packets before it has read that the broker speaks only
// 3.1.1.
func TestConnRefused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := NewBroker(t)
		broker.Version = packet.V311

		near, far := net.Pipe()
		conn := broker.Serve(far)
		client := newPeer(t, near, packet.V5)

		client.open()
		client.send(&packet.Disconnect{ReasonCode: packet.DisconnectWithWill})
		<-conn.Done()
		assert.Len(t, conn.Received[*packet.Disconnect](), 1)
	})
}

// TestConnReports proves that a mistake of the test or of the client fails the test, and that a lost connection does
// not.
func TestConnReports(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// version is the version of the connection.
		version packet.Version
		// act makes the mistake.
		act func(client *peer, conn *Conn)
		// want is the start of the error, or empty for none.
		want string
	}{
		"packet of the test": {packet.V5, func(_ *peer, conn *Conn) {
			conn.Send(&packet.Publish{Topic: "home/#"})
		}, "mqtttest: the broker cannot send this PUBLISH packet: "},
		"packet of a client from the test": {packet.V5, func(_ *peer, conn *Conn) {
			conn.Send(&packet.PingReq{})
		}, "mqtttest: the broker cannot send this PINGREQ packet: "},
		"end from the test on 3.1.1": {packet.V311, func(_ *peer, conn *Conn) {
			conn.Send(&packet.Disconnect{})
		}, "mqtttest: the broker cannot send this DISCONNECT packet: "},
		"packet of a broker from the client": {packet.V5, func(client *peer, _ *Conn) {
			client.send(&packet.PingResp{})
		}, "mqtttest: the client broke a rule of the protocol: "},
		"reason code that does not exist": {packet.V5, func(client *peer, _ *Conn) {
			_, err := client.conn.Write([]byte{0xe0, 1, 0xff})
			require.NoError(client.t, err)
		}, "mqtttest: the client broke a rule of the protocol: "},
		"cut in a packet": {packet.V5, func(client *peer, _ *Conn) {
			_, err := client.conn.Write([]byte{0x30, 9, 0})
			require.NoError(client.t, err)
			require.NoError(client.t, client.conn.Close())
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				notes := record(t)
				broker := NewBroker(notes)
				client := join(t, broker, test.version).login()

				test.act(client, broker.Conns()[0])
				synctest.Wait()

				if test.want == "" {
					assert.Empty(t, notes.noted())

					return
				}

				require.Len(t, notes.noted(), 1)
				assert.Contains(t, notes.noted()[0], test.want)
			})
		})
	}
}

// TestConnNote proves that the version of the connection is known as soon as a test can find the CONNECT packet.
func TestConnNote(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		near, far := net.Pipe()
		conn := newConn(NewBroker(t), far, "", 1)

		assert.True(t, conn.note(&packet.Connect{Version: packet.V5}))
		conn.Send(&packet.ConnAck{})
		assert.NotEmpty(t, conn.outbox.next())
		require.NoError(t, near.Close())
	})
}
