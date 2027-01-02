// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package journal

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"slices"
)

// Seed is what the checksums of a journal start from. It comes from the salt.
type Seed uint32

// State is what a journal holds.
type State struct {
	// Records holds the records. They share memory with the journal.
	Records map[string][]byte
	// Size is the size of the intact part. What follows it is a change that was not written in full.
	Size int
	// Seed is the seed of the checksums.
	Seed Seed
}

// A journal starts with its magic, a random salt and the checksum of the salt. Frames follow, one for each
// change:
//
//	length of the body  4 bytes
//	checksum of length  4 bytes
//	checksum of body    4 bytes
//	body
//
// A body holds operations. Each one is a byte that names it, then a key and for a saved record its value.
// Both have their length in front. Numbers are big-endian, and lengths in the body are varints.
//
// The salt goes into every checksum. A frame from anywhere else therefore never counts, such as one in the
// content of a record or one from an older file that had the same place on the disk.
const (
	// magic is the start of a journal. Its last byte is the version of the format.
	magic = "MQTTJNL\x01"
	// saltSize is the size of the salt.
	saltSize = 8
	// lengthSize is the size of the length and of each checksum.
	lengthSize = 4
	// fileHeader is the size of what comes before the frames.
	fileHeader = len(magic) + saltSize + lengthSize
	// frameHeader is the size of what comes before the body.
	frameHeader = 3 * lengthSize
	// opSave writes a record.
	opSave = 1
	// opRemove deletes a record.
	opRemove = 2
)

// ErrCorrupt reports a journal that is damaged or that this package did not write.
var ErrCorrupt = errors.New("session file is corrupt")

// castagnoli is the table of the checksums.
var castagnoli = crc32.MakeTable(crc32.Castagnoli) //nolint:gochecknoglobals // It never changes.

// Fits reports whether a change fits in a frame, which has room for less than 4 GiB.
//
// Parameters:
//   - save: the records to write.
//   - remove: the keys of the records to delete.
//
// Returns:
//   - bool: true when it does.
func Fits(save map[string][]byte, remove []string) bool {
	return frameSize(save, remove) <= math.MaxUint32
}

// New returns a journal that holds records and nothing else.
//
// Parameters:
//   - records: the records, or nil for none. Each one fits in a frame.
//
// Returns:
//   - []byte: the journal.
//   - Seed: the seed of its checksums.
func New(records map[string][]byte) ([]byte, Seed) {
	// Each record has a frame of its own, so the size of a frame is no limit for the session.
	size := int64(fileHeader+len(records)*frameHeader) + frameSize(records, nil)
	journal := append(make([]byte, 0, size), magic...)

	journal = append(journal, make([]byte, saltSize)...)

	salt := journal[len(magic):]

	_, _ = rand.Read(salt)

	seed := newSeed(salt)

	journal = binary.BigEndian.AppendUint32(journal, uint32(seed))

	for key, value := range records {
		journal = seed.Append(journal, map[string][]byte{key: value}, nil)
	}

	return journal, seed
}

// Read returns the records at the end of a journal.
//
// Parameters:
//   - journal: the journal.
//
// Returns:
//   - *State: the state.
//   - error: an [ErrCorrupt], or nil.
func Read(journal []byte) (*State, error) {
	const checksumAt = fileHeader - lengthSize

	if len(journal) < fileHeader || string(journal[:len(magic)]) != magic {
		return nil, fmt.Errorf("%w: it does not start like one", ErrCorrupt)
	}

	seed := newSeed(journal[len(magic):checksumAt])
	if binary.BigEndian.Uint32(journal[checksumAt:]) != uint32(seed) {
		return nil, fmt.Errorf("%w at its salt", ErrCorrupt)
	}

	state := &State{Records: map[string][]byte{}, Size: fileHeader, Seed: seed}

	for state.Size < len(journal) {
		rest := journal[state.Size:]

		body, size, ok := state.Seed.nextFrame(rest)
		if !ok {
			// Each change is on the disk before the next one starts, so only the last one can be incomplete.
			if state.Seed.hasFrame(rest) {
				return nil, fmt.Errorf("%w at byte %d", ErrCorrupt, state.Size)
			}

			break
		}

		err := replayBody(state.Records, body)
		if err != nil {
			return nil, fmt.Errorf("%w at byte %d", err, state.Size)
		}

		state.Size += size
	}

	return state, nil
}

// RecordSize returns the most bytes that a record takes in a journal.
//
// Parameters:
//   - key: the key.
//   - value: the content.
//
// Returns:
//   - int64: the number of bytes.
func RecordSize(key string, value []byte) int64 {
	return int64(1 + 2*binary.MaxVarintLen64 + len(key) + len(value))
}

// appendBytes adds bytes with their length in front.
//
// Parameters:
//   - dst: the slice to append to.
//   - data: the bytes.
//
// Returns:
//   - []byte: the extended slice.
func appendBytes(dst, data []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(data)))

	return append(dst, data...)
}

// frameSize returns the most bytes that the frame of a change takes.
//
// Parameters:
//   - save: the records to write.
//   - remove: the keys of the records to delete.
//
// Returns:
//   - int64: the number of bytes.
func frameSize(save map[string][]byte, remove []string) int64 {
	size := int64(frameHeader)

	for key, value := range save {
		size += RecordSize(key, value)
	}

	for _, key := range remove {
		size += RecordSize(key, nil)
	}

	return size
}

// newSeed returns the seed for a salt.
//
// Parameters:
//   - salt: the salt.
//
// Returns:
//   - Seed: the seed.
func newSeed(salt []byte) Seed {
	return Seed(crc32.Checksum(salt, castagnoli))
}

// replayBody applies the operations of a frame.
//
// Parameters:
//   - records: the records.
//   - body: the body of the frame.
//
// Returns:
//   - error: an [ErrCorrupt], or nil.
func replayBody(records map[string][]byte, body []byte) error {
	for len(body) > 0 {
		operation := body[0]

		key, size, ok := splitBytes(body[1:])
		if !ok {
			return ErrCorrupt
		}

		body = body[1+size:]

		switch operation {
		case opSave:
			value, size, ok := splitBytes(body)
			if !ok {
				return ErrCorrupt
			}

			records[string(key)] = value
			body = body[size:]
		case opRemove:
			delete(records, string(key))
		default:
			return ErrCorrupt
		}
	}

	return nil
}

// splitBytes splits off bytes that have their length in front.
//
// Parameters:
//   - data: the data.
//
// Returns:
//   - []byte: the bytes.
//   - int: the size of the bytes and their length.
//   - bool: false when the data is too short.
func splitBytes(data []byte) ([]byte, int, bool) {
	length, size := binary.Uvarint(data)
	if size <= 0 || length > uint64(len(data)-size) { //nolint:gosec // The size is at most that of the data.
		return nil, 0, false
	}

	end := size + int(length) //nolint:gosec // It is within the data.

	return data[size:end:end], end, true
}

// Append adds the frame of a change to a journal.
//
// Parameters:
//   - journal: the journal so far, or nil.
//   - save: the records to write.
//   - remove: the keys of the records to delete. The change has to fit, as [Fits] reports.
//
// Returns:
//   - []byte: the journal.
func (s Seed) Append(journal []byte, save map[string][]byte, remove []string) []byte {
	start := len(journal)

	journal = slices.Grow(journal, int(frameSize(save, remove)))
	journal = append(journal, make([]byte, frameHeader)...)

	for _, key := range slices.Sorted(maps.Keys(save)) {
		journal = append(journal, opSave)
		journal = appendBytes(journal, []byte(key))
		journal = appendBytes(journal, save[key])
	}

	for _, key := range remove {
		journal = append(journal, opRemove)
		journal = appendBytes(journal, []byte(key))
	}

	header, body := journal[start:start+frameHeader], journal[start+frameHeader:]
	binary.BigEndian.PutUint32(header, uint32(len(body))) //nolint:gosec // The change fits.
	binary.BigEndian.PutUint32(header[lengthSize:], s.checksum(header[:lengthSize]))
	binary.BigEndian.PutUint32(header[2*lengthSize:], s.checksum(body))

	return journal
}

// checksum returns the checksum of data.
//
// Parameters:
//   - data: the data.
//
// Returns:
//   - uint32: the checksum.
func (s Seed) checksum(data []byte) uint32 {
	return crc32.Update(uint32(s), castagnoli, data)
}

// hasFrame reports whether an intact frame starts anywhere in the data.
//
// Parameters:
//   - data: the data from the start of a damaged frame.
//
// Returns:
//   - bool: true when there is one.
func (s Seed) hasFrame(data []byte) bool {
	for start := range data {
		_, _, ok := s.nextFrame(data[start:])
		if ok {
			return true
		}
	}

	return false
}

// nextFrame returns the first frame.
//
// Parameters:
//   - data: the frames.
//
// Returns:
//   - []byte: the body of the frame.
//   - int: the size of the frame.
//   - bool: false when the data does not start with an intact frame.
func (s Seed) nextFrame(data []byte) ([]byte, int, bool) {
	if len(data) < frameHeader || binary.BigEndian.Uint32(data[lengthSize:]) != s.checksum(data[:lengthSize]) {
		return nil, 0, false
	}

	length, body := binary.BigEndian.Uint32(data), data[frameHeader:]
	if uint64(length) > uint64(len(body)) {
		return nil, 0, false
	}

	body = body[:length]

	return body, frameHeader + len(body), binary.BigEndian.Uint32(data[2*lengthSize:]) == s.checksum(body)
}
