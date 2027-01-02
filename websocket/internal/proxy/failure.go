// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package proxy

import (
	"context"
	"errors"
	"io"
	"net"
)

// errAnswer reports an answer that the client cannot read. It is not permanent, because an answer looks the same when
// the connection breaks in the middle of a line.
var errAnswer = errors.New("the answer is cut off, too long or not HTTP")

// Decides reports whether an error says itself if another attempt can help.
//
// Parameters:
//   - failure: the error, or nil.
//
// Returns:
//   - bool: whether it has a method Permanent.
func Decides(failure error) bool {
	_, ok := errors.AsType[interface {
		error
		Permanent() bool
	}](failure)

	return ok
}

// conceal replaces an error that can quote an answer, because a server can copy the URL into its answer.
//
// Parameters:
//   - ctx: the context of the request.
//   - failure: the error of reading the answer.
//
// Returns:
//   - error: errAnswer. It is the failure itself when that comes from the network or the context, or when it has a
//     method Permanent, which only errors of the application have.
func conceal(ctx context.Context, failure error) error {
	_, network := errors.AsType[net.Error](failure)
	cut := errors.Is(failure, io.ErrUnexpectedEOF)

	if network || cut || Decides(failure) || errors.Is(failure, context.Cause(ctx)) {
		return failure
	}

	return errAnswer
}
