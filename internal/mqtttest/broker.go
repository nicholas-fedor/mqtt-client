// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
)

// Broker is the broker's end of a connection. The test tells it what to read and what to send.
type Broker struct {
	// t fails the test when the client does something else than the test expects.
	t testing.TB
	// conn is the connection.
	conn net.Conn
}

// Network joins a client to the brokers of a test, without the network of the machine.
type Network struct {
	// t is the test.
	t testing.TB
	// opened passes the broker's end of each connection to the test.
	opened chan net.Conn
}

// packetConn is the client's end of a connection. It checks that each write holds whole packets.
type packetConn struct {
	net.Conn

	// t fails the test when a write does not.
	t testing.TB
}

// errLength reports a remaining length of more than four bytes.
var errLength = errors.New("length of more than four bytes")

// NewBroker returns the broker's end of a connection.
//
// Parameters:
//   - tb: the test.
//   - conn: the connection.
//
// Returns:
//   - *Broker: the broker.
func NewBroker(tb testing.TB, conn net.Conn) *Broker {
	tb.Helper()

	return &Broker{t: tb, conn: conn}
}

// NewNetwork returns a network without connections.
//
// Parameters:
//   - tb: the test.
//
// Returns:
//   - *Network: the network.
func NewNetwork(tb testing.TB) *Network {
	tb.Helper()

	return &Network{t: tb, opened: make(chan net.Conn)}
}

// Accept waits for the client to open a connection.
//
// Returns:
//   - *Broker: the broker's end of the connection.
func (n *Network) Accept() *Broker {
	n.t.Helper()

	return NewBroker(n.t, <-n.opened)
}

// Dial opens a connection. It is the dial function of the client.
//
// Parameters:
//   - ctx: ends the wait for the test to accept the connection.
//
// Returns:
//   - [net.Conn]: the client's end of the connection. A write blocks until the test has read it.
//   - error: the reason why the context ended, or nil.
func (n *Network) Dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, broker := net.Pipe()

	select {
	case n.opened <- broker:
		return &packetConn{Conn: client, t: n.t}, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("no broker: %w", context.Cause(ctx))
	}
}

// Close closes the connection.
func (b *Broker) Close() {
	b.t.Helper()

	err := b.conn.Close()
	if err != nil {
		b.t.Fatalf("closing the connection: %v", err)
	}
}

// Expect reads packets and fails the test when they are not the ones that it names.
//
// Parameters:
//   - packets: the bytes of each packet.
func (b *Broker) Expect(packets ...[]byte) {
	b.t.Helper()

	for _, want := range packets {
		got := b.Receive()
		if !bytes.Equal(got, want) {
			b.t.Fatalf("the client sent\n% x\ninstead of\n% x", got, want)
		}
	}
}

// ExpectClose fails the test when the client sends another packet instead of closing the connection.
func (b *Broker) ExpectClose() {
	b.t.Helper()

	rest, err := io.ReadAll(b.conn)
	if err != nil {
		b.t.Fatalf("waiting for the end of the connection: %v", err)
	}

	if len(rest) > 0 {
		b.t.Fatalf("the client sent % x instead of closing the connection", rest)
	}
}

// Receive reads a packet. It fails the test when the client closes the connection instead.
//
// Returns:
//   - []byte: the bytes of the packet.
func (b *Broker) Receive() []byte {
	b.t.Helper()

	packet, err := readPacket(b.conn)
	if err != nil {
		b.t.Fatalf("waiting for a packet: %v", err)
	}

	return packet
}

// Send sends packets in one write.
//
// Parameters:
//   - packets: the bytes of each packet.
func (b *Broker) Send(packets ...[]byte) {
	b.t.Helper()

	_, err := b.conn.Write(bytes.Join(packets, nil))
	if err != nil {
		b.t.Fatalf("sending a packet: %v", err)
	}
}

// Write checks the packets and passes them on.
//
// Parameters:
//   - data: the bytes of the packets.
//
// Returns:
//   - int: the number of bytes.
//   - error: the error of the connection, or nil.
func (p *packetConn) Write(data []byte) (int, error) {
	reader := bytes.NewReader(data)

	_, err := readPacket(reader)
	for err == nil && reader.Len() > 0 {
		_, err = readPacket(reader)
	}

	if err != nil {
		p.t.Errorf("a write does not hold whole packets: % x: %v", data, err)
	}

	return p.Conn.Write(data) //nolint:wrapcheck // The client sees the error of the connection.
}

// readPacket reads the bytes of a packet.
//
// Parameters:
//   - source: where to read them.
//
// Returns:
//   - []byte: the bytes.
//   - error: the error of the source, or nil.
func readPacket(source io.Reader) ([]byte, error) {
	const (
		maxHeader    = 5
		continuation = 0x80
		sevenBits    = 7
	)

	packet := make([]byte, 0, maxHeader)

	for len(packet) < 2 || packet[len(packet)-1]&continuation != 0 {
		if len(packet) == maxHeader {
			return nil, errLength
		}

		var next [1]byte

		_, err := io.ReadFull(source, next[:])
		if err != nil {
			return nil, fmt.Errorf("reading the header of a packet: %w", err)
		}

		packet = append(packet, next[0])
	}

	size := 0
	for _, digit := range slices.Backward(packet[1:]) {
		size = size<<sevenBits | int(digit&^continuation)
	}

	header := len(packet)

	packet = slices.Grow(packet, size)[:header+size]

	_, err := io.ReadFull(source, packet[header:])
	if err != nil {
		return nil, fmt.Errorf("reading the rest of a packet: %w", err)
	}

	return packet, nil
}
