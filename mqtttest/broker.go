// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"context"
	"crypto/tls"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Broker is a broker for one test. [NewBroker] returns one. The test sets its fields before the first connection.
type Broker struct {
	// Answer handles each packet of a client. [NewBroker] sets it to [Conn.Accept].
	//
	// It gets the packets of a connection one at a time, and the broker reads on when it returns. Connections do not
	// wait for each other.
	Answer func(conn *Conn, received packet.Packet)
	// TLS turns on TLS for every connection. It needs a certificate.
	TLS *tls.Config
	// t is the test.
	t testing.TB
	// opened holds all connections, so that the end of the test can close them.
	opened []net.Conn
	// clients holds the connections of the clients that the broker has let in, in this order.
	clients []*Conn
	// running counts the goroutines of the broker.
	running sync.WaitGroup
	// mu guards opened, clients and closed.
	mu sync.Mutex
	// Version is the only version that the broker speaks. Without one it speaks 5.0 and 3.1.1.
	//
	// The broker refuses a client of the other version itself. Its packets do not reach Answer.
	Version packet.Version
	// closed reports that the test is over.
	closed bool
}

// NewBroker returns a broker that accepts every client, message and subscription.
//
// At the end of the test the broker closes its connections and waits for Answer to return.
//
// It fails the test when a client sends a packet that breaks a rule of the protocol, or when the test sends one. It
// looks at each packet on its own, so it does not notice an answer with the wrong packet identifier.
//
// Parameters:
//   - tb: the test.
//
// Returns:
//   - *Broker: the broker.
func NewBroker(tb testing.TB) *Broker {
	tb.Helper()

	//nolint:exhaustruct_v5 // The zero values of the mutex and the wait group are ready.
	broker := &Broker{Answer: (*Conn).Accept, TLS: nil, t: tb, opened: nil, clients: nil, Version: 0, closed: false}

	tb.Cleanup(broker.close)

	return broker
}

// Conns returns the connections of the clients so far.
//
// A connection counts once the broker has its CONNECT packet. One that the broker refuses itself does not count, such
// as that of a client of the other version. One that Answer refuses does.
//
// Returns:
//   - []*Conn: the connections in the order of their CONNECT packets, including those that have ended.
func (b *Broker) Conns() []*Conn {
	b.mu.Lock()
	defer b.mu.Unlock()

	return slices.Clone(b.clients)
}

// Dial connects a client in memory. It is a function for the Dial field of the client's configuration.
//
// The connection has no buffer. What the client writes waits until the broker reads it.
//
// Parameters:
//   - address: the address, which [Conn.Address] tells. It can be anything.
//
// Returns:
//   - [net.Conn]: the client's end of the connection.
//   - error: always nil.
func (b *Broker) Dial(_ context.Context, _, address string) (net.Conn, error) {
	client, server := net.Pipe()

	b.start(server, address)

	return client, nil
}

// Listen accepts connections on a port of this machine until the end of the test. The test must not run in a bubble of
// [testing/synctest].
//
// Any program on the machine can connect to the port, and its mistakes also fail the test. The client identifier in the
// CONNECT packet tells the clients apart. To keep other programs out, use [Broker.Dial], or have TLS require a client
// certificate.
//
// Returns:
//   - string: the address, such as "127.0.0.1:41234".
func (b *Broker) Listen() string {
	b.t.Helper()

	listener, err := new(net.ListenConfig).Listen(b.t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		b.t.Fatalf("mqtttest: opening a port: %v", err)
	}

	b.t.Cleanup(func() { _ = listener.Close() })

	b.running.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			b.start(conn, "")
		}
	})

	return listener.Addr().String()
}

// Serve talks to a client over a connection that the test has opened, such as one over WebSocket. It returns at once.
//
// Parameters:
//   - network: the broker's end of the connection. The broker closes it.
//
// Returns:
//   - *Conn: the connection. After the end of the test it is already closed.
func (b *Broker) Serve(network net.Conn) *Conn {
	return b.start(network, "")
}

// add lets a client in.
//
// Parameters:
//   - conn: its connection.
func (b *Broker) add(conn *Conn) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.clients = append(b.clients, conn)
}

// close ends the connections and waits for the goroutines of the broker.
func (b *Broker) close() {
	b.mu.Lock()

	b.closed = true

	opened := b.opened
	b.mu.Unlock()

	for _, network := range opened {
		// A connection from the test can wait for its client here, such as one over WebSocket.
		b.running.Go(func() { _ = network.Close() })
	}

	b.running.Wait()
}

// start serves a connection. After the end of the test it closes the connection instead.
//
// Parameters:
//   - network: the broker's end of the connection.
//   - address: the address that the client dialed, or empty.
//
// Returns:
//   - *Conn: the connection.
func (b *Broker) start(network net.Conn, address string) *Conn {
	b.mu.Lock()

	closed := b.closed
	conn := newConn(b, network, address, len(b.opened)+1)

	if !closed {
		b.opened = append(b.opened, network)
		b.running.Go(conn.read)
		b.running.Go(conn.outbox.deliver)
	}

	b.mu.Unlock()

	if closed {
		_ = network.Close()

		// What the test still sends is lost. An error could not be reported any more.
		conn.Close()
		close(conn.done)
	}

	return conn
}
