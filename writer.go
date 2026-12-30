// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import "context"

// spareSize is the most bytes of memory that the writer keeps for the next packets. It is several times what the
// session hands out at once.
const spareSize = 256 << 10

// collect puts together what the writer writes next.
//
// Parameters:
//   - batch: an empty slice with memory to use.
//
// Returns:
//   - []byte: the bytes of whole packets, or none.
//   - bool: true when nothing follows them.
func (t *transport) collect(batch []byte) ([]byte, bool) {
	reason := context.Cause(t.life)

	// After the application has asked for the end, the session has only acknowledgements left. After a failure
	// the broker gets none of what it has.
	if reason == nil || isPlainClose(reason) {
		extended, err := t.session.Next(batch)
		if err != nil && reason == nil {
			// The next batch tells the broker why.
			t.fail(err)

			return nil, false
		}

		if err == nil {
			batch = extended
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	batch = append(batch, t.outgoing...)
	t.outgoing = t.outgoing[:0]

	if reason != nil {
		batch = append(batch, t.farewell...)
	}

	if len(batch) > 0 {
		t.keepAlive.writing(t.stream.now(), len(batch))
	}

	return batch, reason != nil
}

// write writes the packets of the client until the end of the connection.
func (t *transport) write() {
	var (
		batch []byte
		last  bool
	)

	for !last {
		<-t.session.Woken()

		batch, last = t.collect(batch)
		if len(batch) == 0 {
			continue
		}

		err := t.stream.write(batch)
		t.wrote(err)

		if err != nil {
			// The reader still gets to a reason that the broker sent. After the end there is none to wait for.
			if t.life.Err() != nil {
				_ = t.stream.conn.Close()
			}

			return
		}

		t.session.Wrote()

		batch = spare(batch)
	}
}

// wrote notes the end of a write. After an error the client sends nothing more, and the reader has a second to get to
// the reason of the broker.
//
// Parameters:
//   - failure: the error of the write, or nil.
func (t *transport) wrote(failure error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.keepAlive.wrote(t.stream.now())

	if failure != nil {
		t.failure = failure
		t.shut(lost(failure))
		// The end can be decided already, for a reason that the failed write must not replace.
		t.session.Fail(t.reason())
		t.closeAfter(drainTime)
	}
}

// spare returns the memory of a batch that is written, for the next one.
//
// Parameters:
//   - batch: the batch.
//
// Returns:
//   - []byte: the memory, or nil after a large packet. That would otherwise hold its memory for as long as
//     the connection is idle.
func spare(batch []byte) []byte {
	if cap(batch) > spareSize {
		return nil
	}

	return batch[:0]
}
