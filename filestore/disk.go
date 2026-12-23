// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package filestore

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// createDirectory creates a directory with its parents and waits until their names are on the disk.
//
// Parameters:
//   - path: the path of the directory. One that exists stays as it is.
//
// Returns:
//   - error: an error of the file system, or nil.
func createDirectory(path string) error {
	var changed []string

	for missing := filepath.Clean(path); ; missing = filepath.Dir(missing) {
		_, err := os.Stat(missing)

		parent := filepath.Dir(missing)
		if !errors.Is(err, fs.ErrNotExist) || parent == missing {
			break
		}

		changed = append(changed, parent)
	}

	err := os.MkdirAll(path, directoryMode)
	if err != nil {
		return err //nolint:wrapcheck // The caller describes it.
	}

	for _, parent := range changed {
		err = syncDirectory(parent)
		if err != nil {
			return err
		}
	}

	return nil
}

// writeFile writes a file and waits until it is on the disk.
//
// Parameters:
//   - path: the path of the file. One that exists is replaced.
//   - content: the content.
//
// Returns:
//   - error: an error of the file system, or nil. The file is gone when it could not be written in full.
func writeFile(path string, content []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fileMode)
	if err != nil {
		return fmt.Errorf("creating the session file: %w", err)
	}

	_, err = file.Write(content)
	if err == nil {
		err = file.Sync()
	}

	err = errors.Join(err, file.Close())
	if err != nil {
		// What is left would take the space that the next change needs.
		_ = os.Remove(path)

		return fmt.Errorf("writing the session file: %w", err)
	}

	return nil
}
