// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !(darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || windows)

package filestore

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestOpenWithoutLocks proves that a system without file locks gets no store, since two programs could use it at once.
func TestOpenWithoutLocks(t *testing.T) {
	t.Parallel()

	store, err := Open(t.TempDir())
	require.ErrorIs(t, err, errors.ErrUnsupported)
	require.Nil(t, store)
}
