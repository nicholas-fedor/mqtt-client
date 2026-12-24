// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package filestore_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/filestore"
)

// TestRestart proves that the records survive the end of the program, also one that came in the middle of
// a change.
func TestRestart(t *testing.T) {
	t.Parallel()

	directory := filepath.Join(t.TempDir(), "session")

	store, err := filestore.Open(directory)
	require.NoError(t, err)

	records, err := store.Load()
	require.NoError(t, err)
	assert.Empty(t, records)

	require.NoError(t, store.Apply(map[string][]byte{"a": []byte("1"), "b": []byte("2")}, nil))
	require.NoError(t, store.Apply(map[string][]byte{"a": []byte("3")}, []string{"b"}))
	require.NoError(t, store.Apply(nil, nil))
	require.NoError(t, store.Close())

	names, err := filepath.Glob(filepath.Join(directory, "*.journal"))
	require.NoError(t, err)
	require.Len(t, names, 1)

	journal, err := os.ReadFile(names[0])
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(names[0], append(journal, 0, 0, 0, 9), 0o600))
	require.NoError(t, os.WriteFile(names[0]+".new", journal, 0o600))

	for range 2 {
		store, err = filestore.Open(directory)
		require.NoError(t, err)

		records, err = store.Load()
		require.NoError(t, err)
		assert.Equal(t, map[string][]byte{"a": []byte("3")}, records)
		assert.NoFileExists(t, names[0]+".new")
		require.NoError(t, store.Close())
	}
}

// TestInUse proves that a directory belongs to one store at a time.
func TestInUse(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()

	store, err := filestore.Open(directory)
	require.NoError(t, err)

	_, err = filestore.Open(directory)
	require.ErrorIs(t, err, filestore.ErrInUse)
	require.NoError(t, store.Close())

	store, err = filestore.Open(directory)
	require.NoError(t, err)
	require.NoError(t, store.Close())
}

// TestClosed proves that a closed store fails and can be closed again.
func TestClosed(t *testing.T) {
	t.Parallel()

	store, err := filestore.Open(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, store.Close())
	require.NoError(t, store.Close())

	_, err = store.Load()
	require.ErrorIs(t, err, fs.ErrClosed)
	require.ErrorIs(t, store.Apply(map[string][]byte{"a": nil}, nil), fs.ErrClosed)
}
