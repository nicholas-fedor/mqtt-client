// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"maps"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Request is a SUBSCRIBE or an UNSUBSCRIBE packet and its answer.
type Request struct {
	// subscribe is the packet for new subscriptions, or nil.
	subscribe *packet.Subscribe
	// unsubscribe is the packet to end subscriptions, or nil.
	unsubscribe *packet.Unsubscribe
	// done is closed when the outcome is known.
	done chan struct{}
	// answer is the answer. It is set when done is closed.
	answer Answer
	// id is the packet identifier on this connection. It counts once the request is sent.
	id uint16
	// abandoned reports that nobody waits for the answer.
	abandoned bool
	// renewal reports that the session itself makes the request, for a subscription that the broker has
	// lost.
	renewal bool
	// ifNew reports that the broker is to send the retained messages only if it does not have the subscription.
	ifNew bool
}

// Answer is the answer of the broker to a request.
type Answer struct {
	// Err is the reason why there is no answer, or it holds each refusal by the broker, or it is nil.
	Err error
	// Properties holds the properties of the answer, or nil.
	Properties *packet.Properties
	// Codes holds the reason code for each topic filter. It is nil when there is no answer.
	Codes []packet.ReasonCode
}

// requests holds the requests to the broker and the subscriptions that came of them.
type requests struct {
	// link is what the parts of the session share.
	link *link
	// identifiers hands out the packet identifiers.
	identifiers *identifiers
	// hooks builds and reports errors.
	hooks *Hooks
	// subscriptions holds the subscriptions that the broker has confirmed at some time, by topic filter.
	subscriptions map[string]subscription
	// waiting holds the requests that are not sent on this connection, in order.
	waiting []*Request
	// pending holds the requests that are sent on this connection and not answered, in order.
	pending []*Request
}

// Answer returns the answer. It is known once [Request.Done] is closed.
//
// Returns:
//   - Answer: the answer.
func (r *Request) Answer() Answer {
	return r.answer
}

// Done returns a channel that is closed when the outcome is known.
//
// Returns:
//   - <-chan struct{}: the channel.
func (r *Request) Done() <-chan struct{} {
	return r.done
}

// finish makes the answer known.
//
// Parameters:
//   - answer: the answer.
func (r *Request) finish(answer Answer) {
	r.answer = answer
	close(r.done)
}

// packet returns the packet of the request with its packet identifier.
//
// Returns:
//   - packet.Packet: the packet.
func (r *Request) packet() packet.Packet { //nolint:ireturn // It is one of two types.
	if r.subscribe != nil {
		subscribe := *r.subscribe

		subscribe.PacketID = r.id

		if r.ifNew && subscribe.Subscriptions[0].RetainHandling == packet.SendRetained {
			subscribe.Subscriptions = slices.Clone(subscribe.Subscriptions)
			subscribe.Subscriptions[0].RetainHandling = packet.SendRetainedIfNew
		}

		return &subscribe
	}

	unsubscribe := *r.unsubscribe

	unsubscribe.PacketID = r.id

	return &unsubscribe
}

// abandon notes that nobody waits for a request anymore. One that was not sent on this connection is
// never sent.
//
// Parameters:
//   - request: the request.
func (r *requests) abandon(request *Request) {
	request.abandoned = true
	r.waiting = slices.DeleteFunc(r.waiting, func(waiting *Request) bool { return waiting == request })
}

// add puts a request at the end of the queue.
//
// Parameters:
//   - subscribe: the packet for new subscriptions, or nil. Nobody can change it from now on.
//   - unsubscribe: the packet to end subscriptions, or nil. Nobody can change it from now on.
//
// Returns:
//   - *Request: the request.
func (r *requests) add(subscribe *packet.Subscribe, unsubscribe *packet.Unsubscribe) *Request {
	request := &Request{
		subscribe: subscribe, unsubscribe: unsubscribe, done: make(chan struct{}),
		answer: Answer{Err: nil, Properties: nil, Codes: nil}, id: 0, abandoned: false, renewal: false,
		ifNew: false,
	}

	r.waiting = append(r.waiting, request)

	return request
}

// begin starts a connection. The subscriptions that the broker does not have, or may not have, are renewed before
// anything else.
func (r *requests) begin() {
	waiting := r.waiting

	r.waiting = nil

	for _, filter := range slices.Sorted(maps.Keys(r.subscriptions)) {
		kept := r.subscriptions[filter]

		// The retained messages of a subscription that the broker still has have arrived. This holds only for one
		// connection, because the next ones can be lost with it. 3.1.1 has no way to say so.
		ifNew := kept.doubted && r.link.terms.Present && r.link.terms.Version == packet.V5

		if !r.link.terms.Present || kept.doubted {
			// A client that restarts before the broker answers has to ask again.
			kept.confirmed = false
			kept.doubted = false
			r.keep(filter, kept)
		}

		if !kept.confirmed {
			renewal := r.add(kept.subscribe, nil)

			renewal.renewal = true
			renewal.ifNew = ifNew
		}
	}

	r.waiting = append(r.waiting, waiting...)
}

// close ends every wait.
//
// Parameters:
//   - reason: the reason.
func (r *requests) close(reason error) {
	for _, request := range slices.Concat(r.pending, r.waiting) {
		request.finish(Answer{Err: reason, Properties: nil, Codes: nil})
	}

	r.pending = nil
	r.waiting = nil
}

// end ends a connection. The requests without an answer are sent again on the next one.
func (r *requests) end() {
	for _, request := range r.pending {
		r.identifiers.release(request.id)
	}

	r.waiting = slices.DeleteFunc(slices.Concat(r.pending, r.waiting), func(request *Request) bool {
		return request.abandoned || request.renewal
	})
	r.pending = nil
}

// ready reports whether a request can be sent.
//
// Returns:
//   - bool: true when one can.
func (r *requests) ready() bool {
	return len(r.waiting) > 0 && r.identifiers.free()
}

// send writes requests until the batch is full.
//
// Parameters:
//   - dst: the slice to append to.
//
// Returns:
//   - []byte: the extended slice.
func (r *requests) send(dst []byte) []byte {
	for r.ready() && len(dst) < batchSize {
		request := r.waiting[0]

		r.waiting[0] = nil
		r.waiting = r.waiting[1:]

		extended, err := r.write(dst, request)
		if err != nil {
			r.fail(request, RequestError(err))

			continue
		}

		dst = extended

		r.pending = append(r.pending, request)
	}

	return dst
}

// write writes a request and gives it a packet identifier.
//
// Parameters:
//   - dst: the slice to append to.
//   - request: the request.
//
// Returns:
//   - []byte: the extended slice, or dst as it was after an error.
//   - error: the reason why the request cannot be sent, or nil.
func (r *requests) write(dst []byte, request *Request) ([]byte, error) {
	request.id = r.identifiers.take()

	extended, err := r.link.terms.Append(dst, request.packet())
	if err != nil {
		r.identifiers.release(request.id)

		return dst, err
	}

	return extended, nil
}
