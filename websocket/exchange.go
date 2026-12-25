// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"sync/atomic"
)

// traced is the context of a request with a trace. The trace is gone once the transport has asked for a connection. It
// does not apply to HTTP requests that a dial function of the application makes with the context.
type traced struct {
	// Context is the context without the trace.
	context.Context //nolint:containedctx // The type is a context itself.

	// trace is the context with the trace.
	trace context.Context //nolint:containedctx // The type is a context itself.
	// asked is whether the transport has asked for a connection.
	asked *atomic.Bool
}

// Value returns a value of the context.
//
// Parameters:
//   - key: the key of the value.
//
// Returns:
//   - any: the value, or nil.
func (t *traced) Value(key any) any {
	if t.asked.Load() {
		return t.Context.Value(key)
	}

	return t.trace.Value(key)
}

// exchange sends a request with a transport. Its error does not quote an answer that the transport cannot read.
//
// Parameters:
//   - transport: the transport.
//   - request: the request.
//
// Returns:
//   - [*http.Response]: the answer. The caller has to close its body.
//   - error: the reason why there is no answer, or nil.
func exchange(transport *http.Transport, request *http.Request) (*http.Response, error) {
	var asked, reading atomic.Bool

	ctx := request.Context()
	// The transport reads the trace before it asks for a connection. It keeps the trace for these two steps, also when
	// it sends the request again. An answer to an earlier try says nothing about the error of the next one.
	//
	//nolint:exhaustruct_v5 // The other steps of a request do not matter here.
	trace := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) {
			asked.Store(true)
			reading.Store(false)
		},
		GotFirstResponseByte: func() { reading.Store(true) },
	})

	// The trace has the hooks of the application too. One of them can refuse an interim answer, and the transport then
	// returns its error.
	hooks := httptrace.ContextClientTrace(trace)
	if check := hooks.Got1xxResponse; check != nil {
		hooks.Got1xxResponse = func(code int, header textproto.MIMEHeader) error {
			err := check(code, header)
			if err != nil {
				reading.Store(false)
			}

			return err
		}
	}

	//nolint:contextcheck // The context is that of the request.
	response, err := transport.RoundTrip(request.WithContext(&traced{Context: ctx, trace: trace, asked: &asked}))

	switch {
	case err == nil:
		return response, nil
	case reading.Load():
		return nil, conceal(ctx, err)
	default:
		return nil, err //nolint:wrapcheck // The HTTP client describes it.
	}
}
