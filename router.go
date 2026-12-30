// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Router is a [Handler] that passes each message to the functions whose topic filter matches. The zero
// value is ready for use, and its methods can be called at any time from any goroutine.
//
// A message that matches more than one filter goes to each function, in the order in which they were added.
// One that matches none counts as dropped. The broker gets its acknowledgement, and [Config.OnError] gets an
// [ErrDropped].
type Router struct {
	// routes holds the functions. The slice is replaced and never changed.
	routes []route
	// mu guards routes.
	mu sync.Mutex
}

// route is a function for the messages that match a topic filter.
type route struct {
	// handle is the function.
	handle HandlerFunc
	// filter is the topic filter.
	filter string
}

// usualTakers is how many functions a message rarely exceeds.
const usualTakers = 4

// errNoRoute reports a message that no function takes.
var errNoRoute = errors.New("no topic filter of the router matches")

// Handle adds a function. It takes the place of an earlier one for the same topic filter.
//
// The broker does not learn of the topic filter. That is what [Client.Subscribe] is for.
//
// Parameters:
//   - filter: the topic filter. The share name of a shared subscription does not matter.
//   - handle: the function.
//
// Returns:
//   - error: a [packet.ErrMalformed] when the topic filter is not valid, or nil.
func (r *Router) Handle(filter string, handle HandlerFunc) error {
	err := packet.ValidateTopicFilter(filter)
	if err != nil {
		return err //nolint:wrapcheck // The error names the topic filter.
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.routes = append(r.without(filter), route{handle: handle, filter: filter})

	return nil
}

// Receive passes a message to the functions.
//
// Parameters:
//   - ctx: the context for the functions.
//   - delivery: the message.
func (r *Router) Receive(ctx context.Context, delivery *Delivery) {
	r.mu.Lock()

	routes := r.routes
	r.mu.Unlock()

	takers := make([]HandlerFunc, 0, usualTakers)

	for _, route := range routes {
		if packet.Match(route.filter, delivery.Topic) {
			takers = append(takers, route.handle)
		}
	}

	// A function can be another router, so only the last one to find nobody knows that there is nobody.
	left := atomic.AddInt32(&delivery.takers, int32(len(takers)-1)) //nolint:gosec // It is a small number.
	if left == 0 && delivery.client != nil {
		delivery.client.inbox.Drop(delivery.Topic, delivery.received, errNoRoute)
	}

	for _, take := range takers {
		take(ctx, delivery)
	}
}

// Remove removes the function for a topic filter, if there is one.
//
// Parameters:
//   - filter: the topic filter.
func (r *Router) Remove(filter string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.routes = r.without(filter)
}

// without returns a copy of the functions without that of a topic filter. The caller holds mu.
//
// Parameters:
//   - filter: the topic filter.
//
// Returns:
//   - []route: the copy.
func (r *Router) without(filter string) []route {
	return slices.DeleteFunc(slices.Clone(r.routes), func(route route) bool { return route.filter == filter })
}
