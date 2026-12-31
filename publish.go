// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Publication is a message on its way to the broker.
type Publication struct {
	// session is the session of the client.
	session *session.Session
	// message is the message in the session.
	message *session.Message
}

// Result is the answer of the broker to a request.
type Result struct {
	// Reason is the explanation of the broker. It can be empty, and 3.1.1 has none. It can hold line breaks and
	// control characters.
	Reason string
	// UserProperties holds the user properties of the answer.
	UserProperties []UserProperty
	// Code is the reason code. It is a success for a message at QoS 0, which gets no answer.
	Code ReasonCode
}

// Publish sends a message and waits until the broker has it. At QoS 0 it waits until the message is written
// to the connection.
//
// Without a connection the message waits for one.
//
// Parameters:
//   - ctx: bounds the call. When it ends, the message is withdrawn unless it was sent before.
//   - message: the message. Nobody can change its memory during the call. The client keeps no reference to it
//     afterwards.
//
// Returns:
//   - Result: the answer of the broker.
//   - error: a [*ReasonError] when the broker refuses the message, another error, or nil. It is an
//     [ErrUnconfirmed] when the broker may have the message, and an [ErrRequestTooLarge] when a shorter message
//     would help.
func (c *Client) Publish(ctx context.Context, message Message) (Result, error) {
	queued, err := c.enqueue(ctx, message)
	if err != nil {
		return Result{}, err
	}

	var outcome session.Outcome

	select {
	case <-queued.Done():
		outcome = queued.Outcome()
	case <-ctx.Done():
		outcome = c.session.Abandon(queued, c.session.Lapse(ctx))
	}

	return newResult(outcome.Properties, outcome.Code), outcome.Err
}

// PublishAsync puts a message in the queue. Messages are sent in the order of the calls.
//
// Parameters:
//   - ctx: bounds the wait for room in the queue, and nothing after that.
//   - message: the message. The client keeps no reference to its memory.
//
// Returns:
//   - *Publication: the message on its way to the broker.
//   - error: the reason why the message is not in the queue, or nil.
func (c *Client) PublishAsync(ctx context.Context, message Message) (*Publication, error) {
	message.detach()

	queued, err := c.enqueue(ctx, message)
	if err != nil {
		return nil, err
	}

	return &Publication{session: c.session, message: queued}, nil
}

// enqueue checks a message and puts it in the queue.
//
// Parameters:
//   - ctx: bounds the wait for room in the queue.
//   - message: the message. The session shares its memory.
//
// Returns:
//   - *session.Message: the message in the queue.
//   - error: the reason why the message is not in the queue, or nil.
func (c *Client) enqueue(ctx context.Context, message Message) (*session.Message, error) {
	publish, err := message.publish(c.config)
	if err != nil {
		return nil, err
	}

	return c.session.Publish(ctx, &publish) //nolint:wrapcheck // The error says what the call waited for.
}

// Done returns a channel that is closed when the outcome is known.
//
// Returns:
//   - <-chan struct{}: the channel.
func (p *Publication) Done() <-chan struct{} {
	return p.message.Done()
}

// Wait waits until the outcome is known.
//
// Parameters:
//   - ctx: bounds the wait. The message stays on its way when it ends.
//
// Returns:
//   - Result: the answer of the broker.
//   - error: what [Client.Publish] returns, or the cause of the end of the context.
func (p *Publication) Wait(ctx context.Context) (Result, error) {
	select {
	case <-p.Done():
	case <-ctx.Done():
	}

	// An outcome that is known counts more than the end of the context.
	select {
	case <-p.Done():
	default:
		return Result{}, fmt.Errorf("waiting for the outcome of the message: %w", p.session.Lapse(ctx))
	}

	outcome := p.message.Outcome()

	return newResult(outcome.Properties, outcome.Code), outcome.Err
}

// newResult returns an answer of the broker.
//
// Parameters:
//   - properties: the properties of the answer, or nil.
//   - code: the reason code.
//
// Returns:
//   - Result: the answer.
func newResult(properties *packet.Properties, code ReasonCode) Result {
	properties = cmp.Or(properties, new(packet.Properties))

	return Result{Reason: properties.ReasonString, UserProperties: properties.UserProperties, Code: code}
}
