// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import "context"

// Within returns a context that also ends with the life of a connection or a client.
//
// Parameters:
//   - ctx: the context of a call.
//   - life: the life. Its cause becomes the cause of the new context.
//
// Returns:
//   - [context.Context]: the context.
//   - func(): frees the context after the call.
func Within(ctx, life context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(life, func() { cancel(context.Cause(life)) })

	return ctx, func() {
		stop()
		cancel(nil)
	}
}
