// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"errors"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// link holds what the parts of a session share: the terms of the connection and what the next batch
// takes along.
type link struct {
	// failure is the reason why the connection has to end, or nil.
	failure error
	// changes holds what has to be stored. It is nil when there is nothing.
	changes changes
	// keys holds the keys of the records that are in the store once the changes are.
	keys map[string]struct{}
	// answers holds the bytes of the acknowledgements that wait for the next batch.
	answers []byte
	// terms holds the terms of the connection.
	terms Terms
	// open reports that there is a connection.
	open bool
	// stored reports that there is a store for a session that outlives its connection.
	stored bool
}

const (
	// batchSize is the number of bytes at which a batch is full. The last packet can go beyond it.
	batchSize = 64 << 10
	// maxAnswers is the most bytes of acknowledgements that wait.
	maxAnswers = 1 << 20
)

// errBacklog reports a broker that sends without reading.
var errBacklog = errors.New("broker does not read the acknowledgements")

// answer adds an acknowledgement to the next batch. The connection has to end when it does not fit.
//
// Parameters:
//   - acknowledgement: the packet.
func (l *link) answer(acknowledgement packet.Packet) {
	if l.failure != nil {
		return
	}

	l.answers, l.failure = l.terms.Append(l.answers, acknowledgement)

	if l.failure == nil && len(l.answers) > maxAnswers {
		l.failure = errBacklog
	}
}

// begin starts a connection.
//
// Parameters:
//   - terms: the terms of the connection.
func (l *link) begin(terms Terms) {
	l.terms = terms
	l.open = true
}

// change notes a change of a record.
//
// Parameters:
//   - key: the key of the record.
//   - record: the content, or nil to delete it.
func (l *link) change(key string, record []byte) {
	if l.changes == nil {
		l.changes = changes{}
	}

	l.changes[key] = record
}

// clear deletes every record.
func (l *link) clear() {
	for key := range l.keys {
		l.remove(key)
	}
}

// durable reports whether changes have to be stored.
//
// Returns:
//   - bool: true when the session outlives the connection and there is a store for it.
func (l *link) durable() bool {
	return l.stored && l.terms.Lasting
}

// end ends the connection.
func (l *link) end() {
	l.open = false
	l.answers = nil
	l.failure = nil
}

// holds reports whether there is a record.
//
// Parameters:
//   - key: the key of the record.
//
// Returns:
//   - bool: true when there is one.
func (l *link) holds(key string) bool {
	_, found := l.keys[key]

	return found
}

// remove deletes a record.
//
// Parameters:
//   - key: the key of the record. There need not be one.
func (l *link) remove(key string) {
	if l.holds(key) {
		delete(l.keys, key)
		l.change(key, nil)
	}
}

// save writes a record, if the session is durable.
//
// Parameters:
//   - key: the key of the record.
//   - content: appends the content to a slice.
func (l *link) save(key string, content func(record []byte) []byte) {
	if l.durable() {
		l.keys[key] = struct{}{}
		l.change(key, content([]byte{recordVersion}))
	}
}
