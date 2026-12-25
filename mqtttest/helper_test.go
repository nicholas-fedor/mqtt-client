// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// recorder stands for the test of a broker. It notes errors instead of failing, and it can end before the real test.
type recorder struct {
	testing.TB

	errors   []string
	logs     []string
	cleanups []func()
	mu       sync.Mutex
}

// peer is the client's end of a connection to a broker.
type peer struct {
	t       *testing.T
	conn    net.Conn
	reader  *packet.Reader
	version packet.Version
}

// deaf is a connection to a client that has gone, but whose last packets are still there to read.
type deaf struct {
	net.Conn
}

// slow is a connection that takes a minute to close.
type slow struct {
	net.Conn
}

// record returns a recorder that ends with the test at the latest.
func record(t *testing.T) *recorder {
	t.Helper()

	notes := &recorder{TB: t}
	t.Cleanup(notes.end)

	return notes
}

// Cleanup adds a function for the end.
func (r *recorder) Cleanup(cleanup func()) {
	r.cleanups = append(r.cleanups, cleanup)
}

// Errorf notes an error.
func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

// Logf notes a line of the log.
func (r *recorder) Logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.logs = append(r.logs, fmt.Sprintf(format, args...))
}

// Close closes the connection and waits.
func (s slow) Close() error {
	err := s.Conn.Close()

	time.Sleep(time.Minute)

	return err
}

// Write fails.
func (deaf) Write([]byte) (int, error) {
	return 0, io.ErrClosedPipe
}

// end calls the functions for the end, the last one first.
func (r *recorder) end() {
	for _, cleanup := range slices.Backward(r.cleanups) {
		cleanup()
	}

	r.cleanups = nil
}

// noted returns the errors so far.
func (r *recorder) noted() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.errors
}

// join opens a connection to a broker without sending anything.
func join(t *testing.T, broker *Broker, version packet.Version) *peer {
	t.Helper()

	conn, err := broker.Dial(t.Context(), "tcp", "broker.example.com:1883")
	require.NoError(t, err)

	return newPeer(t, conn, version)
}

// newPeer returns the client's end of a connection.
func newPeer(t *testing.T, conn net.Conn, version packet.Version) *peer {
	t.Helper()

	return &peer{t: t, conn: conn, reader: packet.NewReader(conn, version, 0), version: version}
}

// expect fails the test unless the broker sends a packet.
func (p *peer) expect(want packet.Packet) {
	p.t.Helper()

	got, err := p.reader.Read()
	require.NoError(p.t, err)
	assert.Equal(p.t, want, got)
}

// expectEnd fails the test unless the broker closes the connection.
func (p *peer) expectEnd() {
	p.t.Helper()

	_, err := p.reader.Read()
	require.ErrorIs(p.t, err, io.EOF)
}

// login has the broker accept the client.
func (p *peer) login() *peer {
	p.t.Helper()

	p.open()
	p.expect(&packet.ConnAck{})

	return p
}

// open sends a CONNECT packet.
func (p *peer) open() {
	p.t.Helper()

	p.send(&packet.Connect{Version: p.version, ClientID: "id", CleanStart: true})
}

// send sends a packet to the broker.
func (p *peer) send(sent packet.Packet) {
	p.t.Helper()

	encoded, err := packet.Append(nil, p.version, sent)
	require.NoError(p.t, err)

	_, err = p.conn.Write(encoded)
	require.NoError(p.t, err)
}
