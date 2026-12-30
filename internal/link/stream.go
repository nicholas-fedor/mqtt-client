// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// stream reads the packets of a network connection and notes when bytes arrive.
type stream struct {
	// conn is the network connection.
	conn net.Conn
	// reader reads the packets. Its source is the stream.
	reader *packet.Reader
	// start is the time that the others count from.
	start time.Time
	// first holds up to two of the first bytes that arrived. It is empty until then.
	first string
	// arrival is when the last bytes arrived.
	arrival atomic.Int64
	// written is when the last packet of the handshake was written.
	written time.Duration
	// closed tells whether the client has closed the connection.
	closed atomic.Bool
	// version is the version of the connection.
	version packet.Version
}

// How the first packet of the other side starts.
const (
	// connAckStart is the first byte of a CONNACK packet.
	connAckStart = byte(packet.TypeConnAck) << 4
	// authStart is the first byte of an AUTH packet.
	authStart = byte(packet.TypeAuth) << 4
	// tlsAlert is how a TLS alert starts in every version of TLS. The bytes are its type and the first half of the
	// version.
	tlsAlert = "\x15\x03"
)

// errHungUp reports the end of the connection without a DISCONNECT packet.
var errHungUp = errors.New("broker closed the connection")

// newStream returns the stream of a network connection.
//
// Parameters:
//   - conn: the network connection.
//   - version: the version of the connection.
//   - limit: the largest packet to accept in bytes, or 0 for any size.
//
// Returns:
//   - *stream: the stream.
func newStream(conn net.Conn, version packet.Version, limit uint32) *stream {
	stream := &stream{
		conn: conn, reader: nil, start: time.Now(), first: "", arrival: atomic.Int64{}, written: 0,
		closed: atomic.Bool{}, version: version,
	}

	stream.reader = packet.NewReader(stream, version, limit)

	return stream
}

// Read reads bytes for the packet reader.
//
// Parameters:
//   - data: takes the bytes.
//
// Returns:
//   - int: the number of bytes.
//   - error: the error of the connection, or nil. It is [io.EOF] too after a first byte that is not MQTT, and
//     [net.ErrClosed] after the client has closed the connection.
func (s *stream) Read(data []byte) (int, error) {
	if s.isForeign() {
		// The first bytes can look like the start of a long packet, whose end never comes.
		return 0, io.EOF
	}

	count, err := s.conn.Read(data)
	if err == nil && s.first == "" && string(data[:count]) == tlsAlert[:1] {
		// Only the second byte tells a TLS alert from another protocol.
		var more int

		more, err = s.conn.Read(data[count:])

		count += more
	}

	if count > 0 {
		s.arrival.Store(int64(s.now()))

		if s.first == "" {
			s.first = string(data[:min(count, len(tlsAlert))])
		}
	}

	if err == nil {
		return count, nil
	}

	if s.closed.Load() {
		// Connections have errors of their own for this, which would look like a reason of the broker.
		return count, net.ErrClosed
	}

	if errors.Is(err, io.EOF) {
		return count, err //nolint:wrapcheck // The packet reader compares the error with io.EOF.
	}

	return count, errtext.Wrap(err)
}

// close closes the network connection at once, which ends every read and write.
func (s *stream) close() {
	s.closed.Store(true)

	_ = s.conn.Close()
}

// isForeign reports whether the other side does not speak MQTT. Only a CONNACK packet or an AUTH packet can answer the
// CONNECT packet of the client.
//
// Returns:
//   - bool: true when the first byte belongs to neither. It is false until a byte has arrived.
func (s *stream) isForeign() bool {
	return s.first != "" && s.first[0] != connAckStart && s.first[0] != authStart
}

// lastArrival returns when the last bytes arrived.
//
// Returns:
//   - [time.Duration]: the time since the start of the stream.
func (s *stream) lastArrival() time.Duration {
	return time.Duration(s.arrival.Load())
}

// lastWords returns the DISCONNECT packet that tells the broker why the client ends the connection.
//
// Parameters:
//   - reason: the reason.
//
// Returns:
//   - []byte: the bytes of the packet. There are none when the broker need not know the reason, or when
//     the version has no packet for it.
func (s *stream) lastWords(reason error) []byte {
	code := packet.CodeOf(reason)

	reported, chosen := errors.AsType[*reportedError](reason)
	if chosen {
		code = reported.code
	} else if code == packet.UnspecifiedError {
		return nil
	}

	return farewell(s.version, code, nil)
}

// next reads the next packet.
//
// Returns:
//   - packet.Packet: the packet.
//   - error: the error of the connection, an error of the packet package when the broker broke a rule, or nil.
func (s *stream) next() (packet.Packet, error) { //nolint:ireturn // Only the first byte tells the type.
	received, err := s.reader.Read()
	if errors.Is(err, io.EOF) {
		return nil, errHungUp
	}

	if err != nil {
		return nil, err //nolint:wrapcheck // The error says that it comes from reading.
	}

	return received, nil
}

// now returns the time.
//
// Returns:
//   - [time.Duration]: the time since the start of the stream.
func (s *stream) now() time.Duration {
	return time.Since(s.start)
}

// write writes bytes to the connection.
//
// Parameters:
//   - data: the bytes of whole packets.
//
// Returns:
//   - error: the error of the connection, or nil.
func (s *stream) write(data []byte) error {
	_, err := s.conn.Write(data)
	if err != nil {
		return errtext.Wrap(err)
	}

	return nil
}

// farewell returns the DISCONNECT packet with a reason code.
//
// Parameters:
//   - version: the version of the connection.
//   - code: the reason code.
//   - properties: the properties, or nil.
//
// Returns:
//   - []byte: the bytes of the packet. There are none when 3.1.1 has no packet for the code or the properties.
func farewell(version packet.Version, code packet.ReasonCode, properties *packet.Properties) []byte {
	encoded, err := packet.Append(nil, version, &packet.Disconnect{Properties: properties, ReasonCode: code})
	if err != nil {
		return nil
	}

	return encoded
}
