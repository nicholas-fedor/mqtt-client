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
	// message is the message in the session.
	message *session.Message
}

// Result is the answer of the broker to a request.
type Result struct {
	// Reason is the explanation of the broker. It can be empty, and 3.1.1 has none.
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
//   - message: the message. The client keeps no reference to its memory.
//
// Returns:
//   - Result: the answer of the broker.
//   - error: a [*ReasonError] when the broker refuses the message, another error, or nil. It is an
//     [ErrUnconfirmed] when the broker may have the message.
func (c *Client) Publish(ctx context.Context, message Message) (Result, error) {
	publication, err := c.PublishAsync(ctx, message)
	if err != nil {
		return Result{}, err
	}

	select {
	case <-publication.Done():
		return newResult(publication.message.Outcome())
	case <-ctx.Done():
		return newResult(c.session.abandon(publication.message, context.Cause(ctx)))
	}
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

	// Another version can turn out to be in use. The message then fails when it is sent.
	publish, err := message.publish(c.config.versions(0)[0])
	if err != nil {
		return nil, err
	}

	queued, err := c.session.publish(ctx, publish)
	if err != nil {
		return nil, err
	}

	return &Publication{message: queued}, nil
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
		return newResult(p.message.Outcome())
	case <-ctx.Done():
	}

	// An outcome that is known counts more than the end of the context.
	select {
	case <-p.Done():
		return newResult(p.message.Outcome())
	default:
		return Result{}, fmt.Errorf("waiting for the outcome of the message: %w", context.Cause(ctx))
	}
}

// newResult returns what a call reports about a message.
//
// Parameters:
//   - outcome: the outcome of the message.
//
// Returns:
//   - Result: the answer of the broker.
//   - error: the reason why the message was not delivered, or nil.
func newResult(outcome session.Outcome) (Result, error) {
	properties := cmp.Or(outcome.Properties, new(packet.Properties))

	return Result{
		Reason: properties.ReasonString, UserProperties: properties.UserProperties, Code: outcome.Code,
	}, outcome.Err
}
