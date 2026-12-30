// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package inbox

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// errStub is an error of the tests.
var errStub = errors.New("stub")

// rig is a queue with what it reports and passes on.
type rig struct {
	*Queue

	t *testing.T
	// finish ends the life of the client.
	finish context.CancelCauseFunc
	// topics holds the topics of the handled messages.
	topics []string
	// reports holds the text of the reported errors.
	reports []string
}

// newRig returns a rig with a connection that takes one message at QoS 1 or 2 at a time. The application takes a
// minute for each message.
func newRig(t *testing.T, config Config) *rig {
	t.Helper()

	life, finish := context.WithCancelCause(t.Context())
	rig := &rig{t: t, finish: finish}

	config.Life = life
	config.Session = session.New(session.Hooks{Report: func(error) {}}, 1<<20, nil)
	config.Handle = func(publish *packet.Publish, _ *session.Delivery) {
		time.Sleep(time.Minute)

		rig.topics = append(rig.topics, publish.Topic)
	}
	config.Report = func(failure error) {
		require.ErrorIs(t, failure, ErrDropped)

		rig.reports = append(rig.reports, failure.Error())
	}
	config.Session.Begin(session.Terms{ReceiveMaximum: 1, Version: packet.V5})

	rig.Queue = NewQueue(config)

	return rig
}

// receive passes messages at QoS 0 to the queue.
func (r *rig) receive(topics ...string) {
	r.t.Helper()

	for _, topic := range topics {
		require.NoError(r.t, r.Receive(&packet.Publish{Topic: topic}))
		synctest.Wait()
	}
}

// receiveOnce passes a message at QoS 1 to the queue, and returns its error.
func (r *rig) receiveOnce(topic string, id uint16) error {
	r.t.Helper()

	return r.Receive(&packet.Publish{Topic: topic, PacketID: id, QoS: packet.AtLeastOnce})
}

// settle waits until the application is done with every message.
func settle() {
	time.Sleep(time.Hour)
	synctest.Wait()
}

// TestQueueReceive proves that the messages are handled in order, and that the memory of handled ones is free again.
func TestQueueReceive(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, Config{MaximumSize: 1})

		for range 2 {
			// The application has the first message, and an empty queue takes one of any size.
			rig.receive("a", "b")
			settle()
		}

		assert.Equal(t, []string{"a", "b", "a", "b"}, rig.topics)
		assert.Zero(t, rig.Dropped())
		assert.Zero(t, rig.size.Load())
	})
}

// TestQueueReceiveTooMuch proves that a full queue drops a message at QoS 0 and takes one at QoS 1.
func TestQueueReceiveTooMuch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, Config{MaximumSize: 1})

		rig.receive("a", "b", "c")
		require.NoError(t, rig.receiveOnce("d", 1))
		settle()
		assert.Equal(t, []string{"a", "b", "d"}, rig.topics)
		assert.Equal(t, uint64(1), rig.Dropped())
		assert.Equal(t, []string{`message dropped: message for "c": queue is full`}, rig.reports)
	})
}

// TestQueueReceiveError proves that a broken rule of the protocol reaches the connection.
func TestQueueReceiveError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, Config{})

		require.NoError(t, rig.receiveOnce("a", 1))
		require.ErrorIs(t, rig.receiveOnce("b", 2), packet.ErrReceiveMaximum)
		settle()
		assert.Equal(t, []string{"a"}, rig.topics)
	})
}

// TestQueueAcknowledges proves that a handled message is acknowledged, unless the application does that. The
// connection takes another message only after the acknowledgement of the first.
func TestQueueAcknowledges(t *testing.T) {
	t.Parallel()

	for name, manual := range map[string]bool{"itself": false, "manually": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newRig(t, Config{ManualAck: manual})

				require.NoError(t, rig.receiveOnce("a", 1))
				settle()

				err := rig.receiveOnce("b", 2)
				if manual {
					require.ErrorIs(t, err, packet.ErrReceiveMaximum)
				} else {
					require.NoError(t, err)
				}

				settle()
			})
		})
	}
}

// TestQueueWithoutAHandler proves that messages are acknowledged when the application takes none.
func TestQueueWithoutAHandler(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, Config{})

		rig.config.Handle = nil

		require.NoError(t, rig.receiveOnce("a\nb", 1))
		require.NoError(t, rig.receiveOnce("c", 2))
		assert.Equal(t, uint64(2), rig.Dropped())
		assert.Equal(t, []string{`message dropped: message for "a\nb": no Handler`}, rig.reports)
	})
}

// TestQueueDrop proves that every dropped message counts, and that one a minute is reported.
func TestQueueDrop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, Config{})
		drop := func(topic string) { rig.Drop(topic, new(session.Delivery), errStub) }

		drop("a")
		time.Sleep(time.Minute - time.Nanosecond)
		drop("b")
		time.Sleep(time.Nanosecond)
		drop("c")
		assert.Equal(t, uint64(3), rig.Dropped())
		assert.Equal(t, []string{
			`message dropped: message for "a": stub`, `message dropped: message for "c": stub`,
		}, rig.reports)
	})
}

// TestQueueAfterTheEnd proves that no waiting message is handled or acknowledged after the end of the client. Only an
// end that the application did not ask for drops them.
func TestQueueAfterTheEnd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason  error
		name    string
		reports []string
	}{
		{link.ErrClosed, "closed", nil},
		{errStub, "failed", []string{`message dropped: message for "b": stub`}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newRig(t, Config{})

				rig.receive("a")
				require.NoError(t, rig.receiveOnce("b", 1))
				rig.finish(test.reason)
				settle()
				assert.Equal(t, []string{"a"}, rig.topics)
				assert.Equal(t, uint64(len(test.reports)), rig.Dropped())
				assert.Equal(t, test.reports, rig.reports)
				require.ErrorIs(t, rig.receiveOnce("c", 2), packet.ErrReceiveMaximum)
			})
		})
	}
}
