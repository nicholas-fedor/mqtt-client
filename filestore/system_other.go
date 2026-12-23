// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !(darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || windows)

package filestore

import (
	"errors"
	"fmt"
	"os"
)

// lockFile fails, because this system has no file locks that Go supports.
//
// Returns:
//   - *[os.File]: always nil.
//   - error: an [errors.ErrUnsupported].
func lockFile(string) (*os.File, error) {
	return nil, fmt.Errorf("locking the session directory: %w", errors.ErrUnsupported)
}

// syncDirectory is never called, because no store opens.
//
// Returns:
//   - error: always nil.
func syncDirectory(string) error {
	return nil
}
