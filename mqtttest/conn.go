// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"context"
	"crypto/tls"
	"net"
	"sync"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Conn is the broker's end of a connection. Its methods can be called from any goroutine.
type Conn struct {
	// Address is the address that the client passed to [Broker.Dial]. It is empty for any other connection.
	Address string
	// broker is the broker.
	broker *Broker
	// network carries the packets, through TLS if the broker uses it.
	network net.Conn
	// outbox is the connection below TLS.
	outbox *outbox
	// done is closed when the broker has stopped reading.
	done chan struct{}
	// received holds the packets of the client in order.
	received []packet.Packet
	// number counts the connections of the broker from 1.
	number int
	// mu guards received, version and final.
	mu sync.Mutex
	// version is the version of the connection, or 0 before the CONNECT packet.
	version packet.Version
	// final reports that the broker has sent its last packet.
	final bool
}

// newConn returns a connection that nobody reads or writes yet.
//
// Parameters:
//   - broker: the broker.
//   - network: the network connection, without the TLS of the broker.
//   - address: the address that the client dialed, or empty.
//   - number: the number of the connection.
//
// Returns:
//   - *Conn: the connection.
func newConn(broker *Broker, network net.Conn, address string, number int) *Conn {
	box := newOutbox(network)
	conn := &Conn{
		Address: address, broker: broker, network: box, outbox: box, done: make(chan struct{}), received: nil,
		number: number, mu: sync.Mutex{}, version: 0, final: false,
	}

	if broker.TLS != nil {
		conn.network = tls.Server(box, broker.TLS)
	}

	return conn
}

// Close closes the connection without a DISCONNECT packet, as a failure of the network does.
//
// It does not wait. The client first gets what was sent before, so its connection stays open until it has read that.
// Its packets get no more answers. Over WebSocket, a client that is still sending can lose the end of a large packet.
func (c *Conn) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.end()
}

// Done tells when the broker has read the last packet of the client.
//
// A test waits for it after the client has disconnected. [Conn.Received] then returns every packet that reached the
// broker.
//
// Returns:
//   - <-chan struct{}: a channel that is closed at that time.
func (c *Conn) Done() <-chan struct{} {
	return c.done
}

// Received returns the packets of one type that the client has sent so far. With [packet.Packet] as the type it returns
// all of them.
//
// Returns:
//   - []Kind: the packets in order. They are not copies, so the test must not change them.
func (c *Conn) Received[Kind packet.Packet]() []Kind {
	c.mu.Lock()
	defer c.mu.Unlock()

	var packets []Kind

	for _, received := range c.received {
		if match, ok := received.(Kind); ok {
			packets = append(packets, match)
		}
	}

	return packets
}

// Send sends packets to the client. It does not wait until the client reads them.
//
// The broker closes the connection after a DISCONNECT packet, and after a CONNACK packet that refuses the client. A
// packet after that is lost, as is one on a closed connection.
//
// Parameters:
//   - packets: the packets. One that a broker cannot send in the version of the connection fails the test.
func (c *Conn) Send(packets ...packet.Packet) {
	c.broker.t.Helper()

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, next := range packets {
		if c.final {
			return
		}

		var encoded []byte

		err := checkBroker(next, c.version)
		if err == nil {
			encoded, err = packet.Append(nil, c.version, next)
		}

		if err != nil {
			c.broker.t.Errorf("mqtttest: the broker cannot send this %s packet: %v", next.Type(), err)

			continue
		}

		_, _ = c.network.Write(encoded) //nolint:errcheck // It fails only when TLS has already ended the connection.

		if isFinal(next) {
			c.end()
		}
	}
}

// answer handles a packet of the client.
//
// Parameters:
//   - received: the packet.
func (c *Conn) answer(received packet.Packet) {
	answers := c.note(received)

	connect, ok := received.(*packet.Connect)
	if ok && !c.open(connect) {
		return
	}

	if answers {
		c.broker.Answer(c, received)
	}
}

// end closes the connection after what was sent before. The caller holds the mutex.
func (c *Conn) end() {
	c.final = true

	_ = c.network.Close()
}

// handshake completes the handshake of TLS, if the connection has one.
//
// Returns:
//   - bool: false when it has failed. The log of the test then has the reason, which TLS does not tell the client.
func (c *Conn) handshake() bool {
	secured, ok := c.network.(*tls.Conn)
	if !ok {
		return true
	}

	// The context of the test ends before its cleanup functions run, and those can still connect.
	err := secured.HandshakeContext(context.WithoutCancel(c.broker.t.Context()))
	if err != nil {
		c.broker.t.Logf("mqtttest: the handshake of TLS failed: %v", err)
	}

	return err == nil
}

// judge decides whether the broker can accept a client. A CONNECT packet that breaks a rule also fails the test.
//
// Parameters:
//   - connect: the CONNECT packet.
//
// Returns:
//   - packet.ReasonCode: the reason to refuse the client, or [packet.Success].
func (c *Conn) judge(connect *packet.Connect) packet.ReasonCode {
	_, err := packet.Append(nil, connect.Version, connect)
	if err != nil {
		c.broker.t.Errorf("mqtttest: the client broke a rule of the protocol: %v", err)
	}

	only := c.broker.Version

	switch {
	case only != 0 && only != connect.Version:
		c.mu.Lock()
		defer c.mu.Unlock()

		// A client of any version reads a refusal in the format of 3.1.1.
		c.version = packet.V311

		return packet.UnsupportedProtocolVersion
	case err == nil:
		return packet.Success
	case connect.Version == packet.V311:
		// Every other mistake in a packet of 3.1.1 has stopped the reader.
		return packet.ClientIdentifierNotValid
	default:
		return packet.CodeOf(err)
	}
}

// note records a packet of the client. A CONNECT packet also sets the version of the connection.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - bool: false when the broker has already sent its last packet, so that there is no answer.
func (c *Conn) note(received packet.Packet) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// A test that finds the CONNECT packet can answer it at once, so the version is there at the same time.
	if connect, ok := received.(*packet.Connect); ok {
		c.version = connect.Version
	}

	c.received = append(c.received, received)

	return !c.final
}

// open lets a client in, or refuses one that the broker must not accept.
//
// Parameters:
//   - connect: the CONNECT packet.
//
// Returns:
//   - bool: true when the client is in.
func (c *Conn) open(connect *packet.Connect) bool {
	code := c.judge(connect)
	if code != packet.Success {
		c.Send(&packet.ConnAck{Properties: nil, ReasonCode: code, SessionPresent: false})

		return false
	}

	c.broker.add(c)

	return true
}

// read handles the packets of the client until its last one or the end of the connection.
func (c *Conn) read() {
	// A client that still writes must not wait for the broker. TLS reads nothing after a failed handshake, but the
	// connection below it does.
	defer c.outbox.drain()
	defer close(c.done)
	defer c.Close()

	if !c.handshake() {
		return
	}

	reader := packet.NewReader(c.network, 0, 0)

	// The version of the client stays the same when the broker refuses it in another one.
	version := packet.Version(0)

	for {
		received, err := reader.Read()
		if err == nil {
			err = inspect(received, version)
		}

		if err != nil {
			// An error of the connection has no reason code of its own.
			if packet.CodeOf(err) != packet.UnspecifiedError {
				c.broker.t.Errorf("mqtttest: the client broke a rule of the protocol: %v", err)
			}

			return
		}

		c.answer(received)

		switch received := received.(type) {
		case *packet.Connect:
			version = received.Version
		case *packet.Disconnect:
			return
		default:
		}
	}
}
