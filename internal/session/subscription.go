// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"errors"
	"fmt"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// subscription is a subscription of the session.
type subscription struct {
	// subscribe is a packet with this subscription alone.
	subscribe *packet.Subscribe
	// confirmed reports that the broker has it. Otherwise each connection starts with a renewal.
	confirmed bool
	// doubted reports that the broker had confirmed it, and can have lost it since then.
	doubted bool
}

// answered ends a request with the answer of the broker, and notes what it says about the subscriptions.
//
// Parameters:
//   - kind: the type of the answer.
//   - id: the packet identifier. An answer that belongs to no request changes nothing.
//   - codes: the reason codes. An UNSUBACK packet of 3.1.1 has none.
//   - properties: the properties, or nil.
//
// Returns:
//   - error: a [packet.ErrProtocol] when the answer does not fit the request, or nil.
func (r *requests) answered(
	kind packet.Type, id uint16, codes []packet.ReasonCode, properties *packet.Properties,
) error {
	position := slices.IndexFunc(r.pending, func(request *Request) bool { return request.id == id })
	if position < 0 {
		return nil
	}

	request := r.pending[position]

	filters, wanted := request.filters()
	if kind != wanted {
		return unexpected(kind, id)
	}

	if len(codes) != len(filters) && (kind == packet.TypeSubAck || r.link.terms.Version == packet.V5) {
		return fmt.Errorf(
			"%w: %s with %d reason codes for %d topic filters", packet.ErrProtocol, kind, len(codes), len(filters),
		)
	}

	if len(codes) == 0 {
		// The packet stands for a success with each topic filter.
		codes = slices.Repeat([]packet.ReasonCode{packet.Success}, len(filters))
	}

	r.pending = slices.Delete(r.pending, position, position+1)
	r.identifiers.release(id)

	var refusals []error

	for index, filter := range filters {
		var refusal error

		if codes[index].IsError() {
			refusal = r.hooks.Refusal(kind, codes[index], filter, properties)
			refusals = append(refusals, refusal)
		}

		r.settle(request, index, refusal)
	}

	request.finish(Answer{Err: errors.Join(refusals...), Properties: properties, Codes: codes})

	return nil
}

// fail ends a request that cannot be sent.
//
// Parameters:
//   - request: the request.
//   - reason: the reason.
func (r *requests) fail(request *Request, reason error) {
	if request.renewal {
		filter := request.subscribe.Subscriptions[0].Filter

		r.forget(filter)
		r.hooks.Report(fmt.Errorf("subscription to %s: %w", errtext.Quote(filter), reason))
	}

	request.finish(Answer{Err: reason, Properties: nil, Codes: nil})
}

// doubt notes that the broker can have lost the subscriptions without a word.
func (r *requests) doubt() {
	for filter, kept := range r.subscriptions {
		if kept.confirmed {
			r.keep(filter, subscription{subscribe: kept.subscribe, confirmed: false, doubted: true})
		}
	}
}

// forget removes a subscription.
//
// Parameters:
//   - filter: the topic filter.
func (r *requests) forget(filter string) {
	delete(r.subscriptions, filter)
	r.link.remove(subscriptionKey(filter))
}

// keep notes a subscription.
//
// Parameters:
//   - filter: the topic filter.
//   - kept: the subscription.
func (r *requests) keep(filter string, kept subscription) {
	r.subscriptions[filter] = kept
	r.link.save(subscriptionKey(filter), kept.record)
}

// settle notes what the broker says about a topic filter of a request.
//
// Parameters:
//   - request: the request.
//   - index: the position of the topic filter in the request.
//   - refusal: the refusal by the broker, or nil.
func (r *requests) settle(request *Request, index int, refusal error) {
	filters, _ := request.filters()

	switch {
	case refusal != nil && request.renewal:
		r.forget(filters[index])
		r.hooks.Report(refusal)
	case refusal != nil:
		// The subscription stays as it was.
		if request.abandoned {
			r.hooks.Report(refusal)
		}
	case request.subscribe == nil:
		r.forget(filters[index])
	default:
		r.keep(filters[index], subscription{subscribe: request.single(index), confirmed: true, doubted: false})
	}
}

// filters returns the topic filters of the request.
//
// Returns:
//   - []string: the topic filters.
//   - packet.Type: the type of the packet that answers the request.
func (r *Request) filters() ([]string, packet.Type) {
	if r.subscribe == nil {
		return r.unsubscribe.Filters, packet.TypeUnsubAck
	}

	filters := make([]string, 0, len(r.subscribe.Subscriptions))
	for _, subscription := range r.subscribe.Subscriptions {
		filters = append(filters, subscription.Filter)
	}

	return filters, packet.TypeSubAck
}

// single returns a SUBSCRIBE packet with one of the subscriptions of the request.
//
// Parameters:
//   - index: the position of the subscription.
//
// Returns:
//   - *packet.Subscribe: the packet.
func (r *Request) single(index int) *packet.Subscribe {
	return &packet.Subscribe{
		Properties: r.subscribe.Properties, Subscriptions: r.subscribe.Subscriptions[index : index+1 : index+1],
		PacketID: 0,
	}
}
