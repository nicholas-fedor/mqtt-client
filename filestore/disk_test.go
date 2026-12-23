// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package filestore

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCreateDirectory proves that a directory is created with its parents, and that one that exists is no
// error.
func TestCreateDirectory(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "a", "b", "c")

	for range 2 {
		require.NoError(t, createDirectory(path))
		assert.DirExists(t, path)
	}

	file := filepath.Join(path, "file")
	require.NoError(t, os.WriteFile(file, nil, fileMode))
	require.Error(t, createDirectory(filepath.Join(file, "d")))
}

// TestWriteFile proves that a file is replaced as a whole, and that one that cannot be created is an error.
func TestWriteFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "file")

	for _, content := range []string{"longer", "short"} {
		require.NoError(t, writeFile(path, []byte(content)))

		written, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, content, string(written))
	}

	require.Error(t, writeFile(filepath.Join(path, "file"), nil))
}

// TestWriteFileOnAFullDisk proves that a file that is not written in full does not stay and take up space.
func TestWriteFileOnAFullDisk(t *testing.T) {
	t.Parallel()

	const full = "/dev/full"

	_, err := os.Stat(full)
	if err != nil {
		t.Skip("the system has no device that is always full")
	}

	path := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.Symlink(full, path))
	require.Error(t, writeFile(path, []byte("content")))

	_, err = os.Lstat(path)
	require.ErrorIs(t, err, fs.ErrNotExist)
}
