// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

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

// consumer passes the messages of the broker to the handler. Its queue outlives a connection.
type consumer struct {
	// start is when the client was made.
	start time.Time
	// life ends when the client is closed. No message goes to the handler after that.
	life context.Context //nolint:containedctx // It stands for the client, not for a call.
	// stopped ends when the client has stopped. It is the context of the handler, which can therefore disconnect
	// with it. A handler that gives up at its end is too late to acknowledge the message.
	stopped context.Context //nolint:containedctx // It stands for the client, not for a call.
	// config is the configuration of the client.
	config *Config
	// session holds the messages until they are acknowledged.
	session *session.Session
	// queue holds the messages that wait for the handler.
	queue *order.Sequence[*Delivery]
	// report takes an error that no call returns.
	report func(failure error)
	// size is the memory that the messages in the queue take, in bytes.
	size atomic.Int64
	// dropped counts the messages that nobody handled.
	dropped atomic.Uint64
	// reportAt is when the next dropped message is reported, as the time since start.
	reportAt atomic.Int64
}

// reportInterval is the time in which one dropped message at most is reported.
const reportInterval = time.Minute

// The reasons why nobody handles a message.
var (
	// errNoHandler reports a client that only publishes.
	errNoHandler = errors.New("no Handler")
	// errNoRoute reports a [Router] without a function for the topic.
	errNoRoute = errors.New("no topic filter of the router matches")
	// errQueueFull reports a handler that does not keep up.
	errQueueFull = errors.New("queue is full")
)

// newConsumer returns a consumer without messages.
//
// Parameters:
//   - life: ends when the client is closed.
//   - stopped: ends when the client has stopped.
//   - config: the configuration of the client.
//   - shared: the session of the client.
//   - report: takes an error that no call returns. It must not wait.
//
// Returns:
//   - *consumer: the consumer.
func newConsumer(
	life, stopped context.Context, config *Config, shared *session.Session, report func(failure error),
) *consumer {
	consumer := &consumer{
		life: life, stopped: stopped, config: config, session: shared, queue: nil, report: report,
		size: atomic.Int64{}, dropped: atomic.Uint64{}, reportAt: atomic.Int64{}, start: time.Now(),
	}

	consumer.queue = order.NewSequence(consumer.handle)

	return consumer
}

// Dropped returns how many received messages nobody handled since the client was made.
//
// Returns:
//   - uint64: the number of messages.
func (c *Client) Dropped() uint64 {
	return c.consumer.dropped.Load()
}

// drop notes that nobody handles a message, and acknowledges it. After the end of the client there is no
// acknowledgement, because the broker can keep the message for the next connection.
//
// Parameters:
//   - delivery: the message.
//   - reason: the reason.
func (c *consumer) drop(delivery *Delivery, reason error) {
	c.dropped.Add(1)

	now, reportAt := int64(time.Since(c.start)), c.reportAt.Load()
	if now >= reportAt && c.reportAt.CompareAndSwap(reportAt, now+int64(reportInterval)) {
		c.report(fmt.Errorf("%w: message for %s: %w", ErrDropped, errtext.Quote(delivery.Topic), reason))
	}

	if c.life.Err() == nil {
		delivery.Ack()
	}
}

// handle passes a message to the handler, unless the client has ended.
//
// Parameters:
//   - delivery: the message.
func (c *consumer) handle(delivery *Delivery) {
	c.size.Add(-int64(delivery.size))

	reason := context.Cause(c.life)

	switch {
	case link.IsPlainClose(reason):
		// The application does not want another message.
		return
	case reason != nil:
		c.drop(delivery, reason)

		return
	default:
	}

	c.config.Handler.Receive(c.stopped, delivery)

	if !c.config.ManualAck {
		delivery.Ack()
	}
}

// receive takes a message of the broker. It never waits for the handler.
//
// Receive Maximum limits the messages at QoS 1 and 2, because each one counts until it is acknowledged.
// Nothing holds back those at QoS 0, so they are dropped when the queue is full.
//
// Parameters:
//   - publish: the message.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (c *consumer) receive(publish *packet.Publish) error {
	received, err := c.session.Receive(publish)
	if err != nil || received == nil {
		return err //nolint:wrapcheck // The error names the packet.
	}

	delivery := newDelivery(c, publish, received)
	waiting := c.size.Load()

	switch {
	case c.config.Handler == nil:
		c.drop(delivery, errNoHandler)
	case publish.QoS == AtMostOnce && waiting > 0 && waiting+int64(delivery.size) > int64(c.config.MaximumQueueSize):
		c.drop(delivery, errQueueFull)
	default:
		c.size.Add(int64(delivery.size))
		c.queue.Add(delivery)
	}

	return nil
}
