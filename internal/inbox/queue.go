// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package inbox

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Config holds what a queue needs from the client.
type Config struct {
	// Life ends when the client is closed. No message goes to the application after that.
	Life context.Context //nolint:containedctx // It stands for the client, not for a call.
	// Session holds the exchange of each message until it is acknowledged.
	Session *session.Session
	// Handle passes a message to the application, and returns when that is done with it. It is nil when the
	// application takes no messages.
	Handle func(publish *packet.Publish, received *session.Delivery)
	// Report takes an error that no call returns. It must not wait.
	Report func(failure error)
	// MaximumSize is the most memory that the waiting messages take before one at QoS 0 is dropped, in bytes.
	MaximumSize int
	// ManualAck leaves the acknowledgement of a handled message to the application.
	ManualAck bool
}

// Queue holds the messages that wait for the application. It outlives a connection.
type Queue struct {
	// start is when the queue was made.
	start time.Time
	// messages holds the messages in the order in which they arrived.
	messages *order.Sequence[message]
	// config holds the values and functions of the client.
	config Config
	// size is the memory that the waiting messages take, in bytes.
	size atomic.Int64
	// dropped counts the messages that nobody handled.
	dropped atomic.Uint64
	// reportAt is when the next dropped message is reported, as the time since start.
	reportAt atomic.Int64
}

// message is a message that waits.
type message struct {
	// publish is the packet with the message.
	publish *packet.Publish
	// received is the exchange of the message.
	received *session.Delivery
	// size is the memory that the message takes, in bytes.
	size int64
}

// reportInterval is the time in which one dropped message at most is reported.
const reportInterval = time.Minute

// ErrDropped reports a message that nobody handled.
var ErrDropped = errors.New("message dropped")

// The reasons why a message does not get to the application.
var (
	// errNoHandler reports a client that only publishes.
	errNoHandler = errors.New("no Handler")
	// errFull reports an application that does not keep up.
	errFull = errors.New("queue is full")
)

// NewQueue returns a queue without messages.
//
// Parameters:
//   - config: the values and functions of the client.
//
// Returns:
//   - *Queue: the queue.
func NewQueue(config Config) *Queue {
	queue := &Queue{
		start: time.Now(), messages: nil, config: config, size: atomic.Int64{}, dropped: atomic.Uint64{},
		reportAt: atomic.Int64{},
	}

	queue.messages = order.NewSequence(queue.handle)

	return queue
}

// Drop notes that nobody handles a message, and acknowledges it. After the end of the client there is no
// acknowledgement, because the broker can keep the message for the next connection.
//
// Parameters:
//   - topic: the topic of the message.
//   - received: the exchange of the message.
//   - reason: the reason.
func (q *Queue) Drop(topic string, received *session.Delivery, reason error) {
	q.dropped.Add(1)

	now, reportAt := int64(time.Since(q.start)), q.reportAt.Load()
	if now >= reportAt && q.reportAt.CompareAndSwap(reportAt, now+int64(reportInterval)) {
		q.config.Report(fmt.Errorf("%w: message for %s: %w", ErrDropped, errtext.Quote(topic), reason))
	}

	if q.config.Life.Err() == nil {
		q.acknowledge(received)
	}
}

// Dropped returns how many messages nobody handled.
//
// Returns:
//   - uint64: the number of messages.
func (q *Queue) Dropped() uint64 {
	return q.dropped.Load()
}

// Receive takes a message of the broker. It never waits for the application.
//
// Receive Maximum limits the messages at QoS 1 and 2, because each one counts until it is acknowledged.
// Nothing holds back those at QoS 0, so they are dropped when the queue is full.
//
// Parameters:
//   - publish: the message.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (q *Queue) Receive(publish *packet.Publish) error {
	received, err := q.config.Session.Receive(publish)
	if err != nil || received == nil {
		return err //nolint:wrapcheck // The error names the packet.
	}

	size, waiting := int64(session.Size(publish)), q.size.Load()

	switch {
	case q.config.Handle == nil:
		q.Drop(publish.Topic, received, errNoHandler)
	case publish.QoS == packet.AtMostOnce && waiting > 0 && waiting+size > int64(q.config.MaximumSize):
		q.Drop(publish.Topic, received, errFull)
	default:
		q.size.Add(size)
		q.messages.Add(message{publish: publish, received: received, size: size})
	}

	return nil
}

// acknowledge tells the broker that the application is done with a message.
//
// Parameters:
//   - received: the exchange of the message.
func (q *Queue) acknowledge(received *session.Delivery) {
	_ = q.config.Session.Acknowledge(received, packet.Success, "") //nolint:errcheck // Every version has a success.
}

// handle passes a message to the application, unless the client has ended.
//
// Parameters:
//   - next: the message.
func (q *Queue) handle(next message) {
	q.size.Add(-next.size)

	reason := context.Cause(q.config.Life)

	switch {
	case link.IsPlainClose(reason):
		// The application does not want another message.
		return
	case reason != nil:
		q.Drop(next.publish.Topic, next.received, reason)

		return
	default:
	}

	q.config.Handle(next.publish, next.received)

	if !q.config.ManualAck {
		q.acknowledge(next.received)
	}
}
