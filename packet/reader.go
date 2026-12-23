// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// Reader reads packets from a connection.
//
// It checks each packet against the rules of the version. After an error it keeps returning that
// error, since a connection that broke a rule has to be closed.
type Reader struct {
	// err is the first error, or nil.
	err error
	// source is the connection.
	source *bufio.Reader
	// fields reads the packet at hand. It is here so that a packet needs no memory for it.
	fields decoder
	// limit is the largest packet to accept in bytes, or 0 for any size.
	limit uint32
	// version is the version of the connection, or 0 before a CONNECT packet named it.
	version Version
	// length holds the bytes of the remaining length of the packet at hand.
	length [maxVarintBytes]byte
}

// trustedSize is how much memory a packet gets before its bytes have arrived. A larger packet gets
// more as it arrives, so a length alone cannot use up memory.
const trustedSize = 64 << 10

// growth is how many times larger the memory of a packet gets when it is full.
const growth = 4

// NewReader returns a [Reader].
//
// Parameters:
//   - source: the connection.
//   - version: the version of the connection. A server passes 0, and then the first packet has to be a
//     [Connect], which sets the version.
//   - limit: the largest packet to accept in bytes, or 0 for any size.
//
// Returns:
//   - *Reader: the reader. With a version that the package does not know, it only returns an
//     [ErrVersion].
func NewReader(source io.Reader, version Version, limit uint32) *Reader {
	var err error

	if version != 0 && !version.supported() {
		err = fmt.Errorf("%w: %s", ErrVersion, version)
	}

	return &Reader{
		err: err, source: bufio.NewReader(source), fields: decoder{}, limit: limit, version: version,
		length: [maxVarintBytes]byte{},
	}
}

// Read reads the next packet. It blocks until the packet is complete.
//
// Returns:
//   - Packet: the packet. It shares no memory with the reader.
//   - error: [io.EOF] when the connection ends between two packets. Another error wraps one of this
//     package or the error of the connection.
func (r *Reader) Read() (Packet, error) { //nolint:ireturn // Only the first byte tells the type.
	if r.err != nil {
		return nil, r.err
	}

	packet, err := r.next()
	if err != nil {
		r.err = err

		return nil, err
	}

	return packet, nil
}

// body reads the length of a packet and the bytes that it counts.
//
// Returns:
//   - []byte: the bytes, in memory of their own.
//   - error: an error that says what is wrong, or nil.
func (r *Reader) body() ([]byte, error) {
	size, err := r.size()
	if err != nil {
		return nil, err
	}

	body := make([]byte, 0, min(size, trustedSize))

	for {
		have := len(body)

		body = body[:cap(body)]

		_, err = io.ReadFull(r.source, body[have:])
		if err != nil {
			return nil, unexpected(err)
		}

		if len(body) == size {
			return body, nil
		}

		body = append(make([]byte, 0, min(size, growth*len(body))), body...)
	}
}

// expect checks the first byte of a packet.
//
// Parameters:
//   - kind: the type of the packet.
//   - flags: the flags.
//
// Returns:
//   - error: an error that says what is wrong, or nil.
func (r *Reader) expect(kind Type, flags byte) error {
	switch {
	case kind == 0:
		return malformedf("%s", kind)
	case kind != TypePublish && flags != fixedFlags(kind):
		return malformedf("reserved flags are set in %s", kind)
	case (r.version == 0) != (kind == TypeConnect):
		return protocolf("unexpected %s", kind)
	default:
		return nil
	}
}

// next reads one packet.
//
// Returns:
//   - Packet: the packet.
//   - error: an error as [Reader.Read] returns it.
func (r *Reader) next() (Packet, error) { //nolint:ireturn // Only the first byte tells the type.
	first, err := r.source.ReadByte()
	if errors.Is(err, io.EOF) {
		return nil, io.EOF
	}

	if err != nil {
		return nil, fmt.Errorf("reading a packet: %w", err)
	}

	kind := Type(first >> typeShift)
	flags := first & flagsMask

	err = r.expect(kind, flags)
	if err != nil {
		return nil, err
	}

	body, err := r.body()
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", kind, err)
	}

	packet := blanks[kind]()

	r.fields = decoder{err: nil, data: body, version: r.version, flags: flags}
	packet.decode(&r.fields)

	err, r.version = r.fields.err, r.fields.version

	// The reader must not keep the memory of the packet.
	r.fields = decoder{}

	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", kind, err)
	}

	return packet, nil
}

// size reads the length of a packet and checks it against the limit.
//
// Returns:
//   - int: the number of bytes that follow.
//   - error: an error that says what is wrong, or nil.
func (r *Reader) size() (int, error) {
	encoded := r.length[:0]

	for more := true; more && len(encoded) < maxVarintBytes; {
		next, err := r.source.ReadByte()
		if err != nil {
			return 0, unexpected(err)
		}

		encoded = append(encoded, next)
		more = next&continuation != 0
	}

	in := decoder{err: nil, data: encoded, version: r.version, flags: 0}
	size := int(in.varint("remaining length"))

	// The limit counts the whole packet, including the first byte and the length.
	total := 1 + len(encoded) + size
	if r.limit != 0 && int64(total) > int64(r.limit) {
		in.fail(fmt.Errorf("%w: %d bytes with a limit of %d", ErrTooLarge, total, r.limit))
	}

	return size, in.err
}

// unexpected describes an error inside a packet.
//
// Parameters:
//   - err: the error of the connection.
//
// Returns:
//   - error: the error, or an [io.ErrUnexpectedEOF] when the connection ended.
func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}

	return err
}
