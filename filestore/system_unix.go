// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd

package filestore

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// lockFile opens a file and locks it. The lock ends with the process at the latest.
//
// Parameters:
//   - path: the path of the file. It is created when it does not exist.
//
// Returns:
//   - *[os.File]: the file. Closing it ends the lock.
//   - error: an [ErrInUse], an error of the file system, or nil.
func lockFile(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, fileMode)
	if err != nil {
		return nil, fmt.Errorf("opening the lock file: %w", err)
	}

	err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return file, nil
	}

	_ = file.Close()

	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil, ErrInUse
	}

	return nil, fmt.Errorf("locking %s: %w", path, err)
}

// syncDirectory waits until the names in a directory are on the disk.
//
// Parameters:
//   - path: the path of the directory.
//
// Returns:
//   - error: an error of the file system, or nil.
func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err //nolint:wrapcheck // The caller describes it.
	}

	return errors.Join(directory.Sync(), directory.Close())
}
