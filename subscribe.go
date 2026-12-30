// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Subscription is a topic filter with its options.
type Subscription struct {
	packet.Subscription

	// UserProperties holds user properties for the broker. Only 5.0 has them.
	UserProperties []UserProperty
	// Identifier comes back in the [Delivery.SubscriptionIdentifiers] of each message that matches, or it is
	// 0 for none. Only 5.0 has it.
	Identifier uint32
}

// anyID is a packet identifier that makes a packet valid until the session chooses one.
const anyID = 1

// errNoHandler reports a subscription whose messages would go nowhere.
var errNoHandler = errors.New("no Handler")

// Subscribe asks the broker for the messages that match topic filters. They go to [Config.Handler].
//
// Without a connection the request waits for one. The client asks again when the broker has lost the
// session.
//
// Parameters:
//   - ctx: bounds the call. When it ends, the broker may still accept a request that was sent. A later refusal
//     goes to [Config.OnError].
//   - subscriptions: the topic filters. One that the broker has already is replaced.
//
// Returns:
//   - []Result: the answer to each subscription. The code of a success is the QoS that the broker grants,
//     which can be lower. It is nil when the broker did not answer all of them.
//   - error: a [*ReasonError] for each refusal, another error, or nil. A refusal does not affect the other
//     subscriptions.
func (c *Client) Subscribe(ctx context.Context, subscriptions ...Subscription) ([]Result, error) {
	switch {
	case c.config.Handler == nil:
		return nil, fmt.Errorf("%w: %w", ErrConfig, errNoHandler)
	case len(subscriptions) == 0:
		return nil, fmt.Errorf("%w: no topic filter", packet.ErrProtocol)
	default:
	}

	packets := subscribePackets(subscriptions)
	for _, subscribe := range packets {
		err := c.config.check(subscribe)
		if err != nil {
			return nil, session.RequestError(err) //nolint:wrapcheck // The error names the packet.
		}
	}

	return c.request(ctx, func() []*session.Request { return c.session.Subscribe(packets) })
}

// Unsubscribe asks the broker to end subscriptions. Messages that are on their way can still arrive.
//
// Without a connection the request waits for one.
//
// Parameters:
//   - ctx: bounds the call. When it ends, the broker may still act on a request that was sent. A later refusal
//     goes to [Config.OnError].
//   - filters: the topic filters, exactly as in the subscriptions.
//
// Returns:
//   - []Result: the answer to each topic filter. It is nil when there is no answer.
//   - error: a [*ReasonError] for each refusal, another error, or nil.
func (c *Client) Unsubscribe(ctx context.Context, filters ...string) ([]Result, error) {
	unsubscribe := &packet.Unsubscribe{Properties: nil, Filters: slices.Clone(filters), PacketID: anyID}

	err := c.config.check(unsubscribe)
	if err != nil {
		return nil, session.RequestError(err) //nolint:wrapcheck // The error names the packet.
	}

	return c.request(ctx, func() []*session.Request { return c.session.Unsubscribe(unsubscribe) })
}

// request makes requests to the broker and waits for the answers.
//
// Parameters:
//   - ctx: bounds the wait.
//   - add: adds the requests to the session.
//
// Returns:
//   - []Result: the answer to each topic filter, or nil when the broker did not answer every request.
//   - error: the refusals of the broker, an [ErrClosed], the cause of the end of the context, or nil.
func (c *Client) request(ctx context.Context, add func() []*session.Request) ([]Result, error) {
	if ctx.Err() != nil {
		return nil, fmt.Errorf("asking the broker: %w", context.Cause(ctx))
	}

	requests := add()

	for _, request := range requests {
		select {
		case <-request.Done():
		case <-ctx.Done():
			known := c.session.AbandonRequests(requests)

			results, err := newResults(known)
			if len(known) < len(requests) {
				results = nil
				err = errors.Join(fmt.Errorf("waiting for the answer of the broker: %w", c.session.Lapse(ctx)), err)
			}

			return results, err
		}
	}

	return newResults(requests)
}

// newResults returns what a call reports about its requests.
//
// Parameters:
//   - requests: the requests, whose outcomes are known.
//
// Returns:
//   - []Result: the answer to each topic filter, or nil when the broker did not answer every request.
//   - error: the refusals of the broker and the reasons why there is no answer, or nil.
func newResults(requests []*session.Request) ([]Result, error) {
	var (
		results  []Result
		failures = make([]error, 0, len(requests))
		answered = true
	)

	for _, request := range requests {
		answer := request.Answer()

		failures = append(failures, answer.Err)
		answered = answered && len(answer.Codes) > 0

		for _, code := range answer.Codes {
			results = append(results, newResult(answer.Properties, code))
		}
	}

	if !answered {
		results = nil
	}

	return results, errors.Join(failures...)
}

// subscribePackets returns the packets for subscriptions. A packet has one Subscription Identifier and one
// set of user properties, so only neighbors with the same ones share it.
//
// Parameters:
//   - subscriptions: the subscriptions.
//
// Returns:
//   - []*packet.Subscribe: the packets.
func subscribePackets(subscriptions []Subscription) []*packet.Subscribe {
	var (
		current *packet.Subscribe
		packets []*packet.Subscribe
	)

	for index := range subscriptions {
		subscription := &subscriptions[index]

		if index == 0 || !subscription.fits(&subscriptions[index-1]) {
			current = &packet.Subscribe{Properties: subscription.properties(), Subscriptions: nil, PacketID: anyID}
			packets = append(packets, current)
		}

		current.Subscriptions = append(current.Subscriptions, subscription.Subscription)
	}

	return packets
}

// fits reports whether the subscription can share a packet with another one.
//
// Parameters:
//   - other: the other subscription.
//
// Returns:
//   - bool: true when it can.
func (s *Subscription) fits(other *Subscription) bool {
	return s.Identifier == other.Identifier && slices.Equal(s.UserProperties, other.UserProperties)
}

// properties returns the properties of the packet for the subscription.
//
// Returns:
//   - *packet.Properties: the properties.
func (s *Subscription) properties() *packet.Properties {
	properties := new(packet.Properties)

	properties.UserProperties = slices.Clone(s.UserProperties)

	if s.Identifier != 0 {
		properties.SubscriptionIdentifiers = []uint32{s.Identifier}
	}

	return properties
}
