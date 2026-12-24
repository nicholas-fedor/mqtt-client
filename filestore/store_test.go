// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package filestore

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openStore opens a store that the end of the test closes.
func openStore(t *testing.T, directory string) *Store {
	t.Helper()

	store, err := Open(directory)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })

	return store
}

// assertRecords checks what a store holds.
func assertRecords(t *testing.T, want map[string][]byte, store *Store) {
	t.Helper()

	records, err := store.Load()
	require.NoError(t, err)
	assert.Equal(t, want, records)
}

// TestStoreFailedWrite proves that a store goes on after a write that failed, without the change that did
// not make it.
func TestStoreFailedWrite(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	store := openStore(t, directory)
	require.NoError(t, store.Apply(map[string][]byte{"a": []byte("1")}, nil))

	// A handle that cannot write stands for a full disk. The part of a change stands for what got through.
	path := filepath.Join(directory, journalName)

	journal, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, append(journal, 1, 2, 3), fileMode))
	require.NoError(t, store.journal.Close())

	store.journal, err = os.Open(path)
	require.NoError(t, err)

	require.Error(t, store.Apply(map[string][]byte{"b": []byte("2")}, nil))
	assertRecords(t, map[string][]byte{"a": []byte("1")}, store)

	require.NoError(t, store.Apply(map[string][]byte{"c": []byte("3")}, nil))
	assertRecords(t, map[string][]byte{"a": []byte("1"), "c": []byte("3")}, store)
	require.NoError(t, store.Close())

	assertRecords(t, map[string][]byte{"a": []byte("1"), "c": []byte("3")}, openStore(t, directory))
}

// TestStoreFailedReplacement proves that a store that cannot replace its file says so and keeps the old
// one.
func TestStoreFailedReplacement(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	store := openStore(t, directory)
	require.NoError(t, store.Apply(map[string][]byte{"a": []byte("1")}, nil))
	require.NoError(t, store.closeJournal())

	// A directory in the place of the new file is in the way.
	obstacle := filepath.Join(directory, newName)
	require.NoError(t, os.Mkdir(obstacle, directoryMode))
	require.Error(t, store.Apply(map[string][]byte{"b": []byte("2")}, nil))
	assertRecords(t, map[string][]byte{"a": []byte("1")}, store)

	require.NoError(t, os.Remove(obstacle))
	require.NoError(t, store.Apply(map[string][]byte{"b": []byte("2")}, nil))
	assertRecords(t, map[string][]byte{"a": []byte("1"), "b": []byte("2")}, store)
}

// TestStoreGone proves that a store whose file is gone or cannot be replaced fails.
func TestStoreGone(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	path := filepath.Join(directory, journalName)
	store := openStore(t, directory)

	require.NoError(t, store.closeJournal())
	require.NoError(t, os.Remove(path))

	_, err := store.Load()
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.ErrorIs(t, store.Apply(nil, []string{"a"}), fs.ErrNotExist)
	require.ErrorIs(t, store.openJournal(), fs.ErrNotExist)

	require.NoError(t, os.MkdirAll(filepath.Join(path, "full"), directoryMode))

	store.size = 0
	require.Error(t, store.Apply(nil, []string{"a"}))
}

// TestStoreCompaction proves that the file does not grow without end, and that nothing is lost when it is
// written anew.
func TestStoreCompaction(t *testing.T) {
	t.Parallel()

	const large = 100 << 10

	directory := t.TempDir()
	store := openStore(t, directory)
	require.NoError(t, store.Apply(map[string][]byte{"kept": []byte("k")}, nil))

	want := map[string][]byte{"kept": []byte("k")}

	var highest int64

	for index := range 40 {
		key := strconv.Itoa(index % 3)
		want[key] = bytes.Repeat([]byte{byte(index)}, large)
		require.NoError(t, store.Apply(map[string][]byte{key: want[key]}, nil))

		highest = max(highest, store.size)
	}

	assert.LessOrEqual(t, highest, int64(minCompaction))
	assertRecords(t, want, store)
	require.NoError(t, store.Close())
	assertRecords(t, want, openStore(t, directory))
}

// TestStoreOpenFails proves that each step of opening can fail with an error.
func TestStoreOpenFails(t *testing.T) {
	t.Parallel()

	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, fileMode))

	_, err := Open(file)
	require.Error(t, err)

	for _, name := range []string{lockName, journalName, newName} {
		directory := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(directory, name, "full"), directoryMode))

		_, err = Open(directory)
		require.Error(t, err, name)
	}

	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, journalName), []byte("something else"), fileMode))

	_, err = Open(directory)
	require.ErrorIs(t, err, ErrCorrupt)
	require.NoError(t, os.Remove(filepath.Join(directory, journalName)))
	openStore(t, directory)
}

// TestStorePrivate proves that other users cannot read the messages.
func TestStorePrivate(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("Windows has no permission bits")
	}

	directory := filepath.Join(t.TempDir(), "new", "session")
	store := openStore(t, directory)
	require.NoError(t, store.Apply(map[string][]byte{"a": nil}, nil))

	require.NoError(t, filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
		info, infoErr := entry.Info()
		assert.Zero(t, info.Mode().Perm()&0o077, path)

		return errors.Join(err, infoErr)
	}))
}

// TestStoreDamage proves that damage to a change that was on the disk is an error while the store is open,
// also at the end of the file.
func TestStoreDamage(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	path := filepath.Join(directory, journalName)
	store := openStore(t, directory)

	require.NoError(t, store.Apply(map[string][]byte{"a": []byte("1")}, nil))
	require.NoError(t, store.Apply(map[string][]byte{"b": []byte("2")}, nil))
	require.NoError(t, store.closeJournal())

	journal, err := os.ReadFile(path)
	require.NoError(t, err)

	for name, damaged := range map[string][]byte{
		"cut off": journal[:len(journal)-1], "changed": append(journal[:len(journal)-1:len(journal)-1], 'x'),
	} {
		require.NoError(t, os.WriteFile(path, damaged, fileMode))

		_, err = store.Load()
		require.ErrorIs(t, err, ErrCorrupt, name)
		require.ErrorIs(t, store.Apply(nil, []string{"a"}), ErrCorrupt, name)
	}

	require.NoError(t, os.WriteFile(path, journal, fileMode))
	assertRecords(t, map[string][]byte{"a": []byte("1"), "b": []byte("2")}, store)
}
