// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package filestore

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// errSharing is the error for a file that another handle has open without sharing it.
const errSharing syscall.Errno = 32

// lockFile opens a file without sharing it, which locks it. The lock ends with the process at the latest.
//
// Parameters:
//   - path: the path of the file. It is created when it does not exist.
//
// Returns:
//   - *[os.File]: the file. Closing it ends the lock.
//   - error: an [ErrInUse], an error of the file system, or nil.
func lockFile(path string) (*os.File, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, fmt.Errorf("opening the lock file: %w", err)
	}

	handle, err := syscall.CreateFile(
		name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil, syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0,
	)
	if errors.Is(err, errSharing) {
		return nil, ErrInUse
	}

	if err != nil {
		return nil, fmt.Errorf("locking %s: %w", path, err)
	}

	return os.NewFile(uintptr(handle), path), nil
}

// syncDirectory does nothing. The file system keeps the names in a directory in order on its own.
//
// Returns:
//   - error: always nil.
func syncDirectory(string) error {
	return nil
}
