// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package filestore

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/nicholas-fedor/mqtt-client/filestore/internal/journal"
)

// Store keeps the records of a session in a directory. Its methods can be called from any goroutine.
type Store struct {
	// lock is the file whose lock keeps other stores out of the directory.
	lock *os.File
	// journal is the file with the changes, open for writing at its end. It is nil when it has to be
	// written anew before the next change.
	journal *os.File
	// opened holds the records that opening the store has read, until the first use of the store. It is nil
	// after that.
	opened map[string][]byte
	// sizes holds the size of each record in the journal, by key.
	sizes map[string]int64
	// directory is the path of the directory.
	directory string
	// size is the size of the intact part of the journal.
	size int64
	// live is the size of the records that count.
	live int64
	// seed is the seed of the checksums in the journal.
	seed journal.Seed
	// mu guards the fields.
	mu sync.Mutex
	// closed reports that the store is closed.
	closed bool
}

const (
	// journalName is the name of the file with the changes.
	journalName = "session.journal"
	// newName is the name of the file that replaces it.
	newName = "session.journal.new"
	// lockName is the name of the file that is locked.
	lockName = "session.lock"
	// directoryMode keeps other users out, because messages can be confidential.
	directoryMode fs.FileMode = 0o700
	// fileMode does the same in a directory that is open to others.
	fileMode fs.FileMode = 0o600
	// minCompaction is the size below which a journal is never written anew to save space.
	minCompaction = 1 << 20
	// maxGarbage is how many times larger than its records a journal can be.
	maxGarbage = 2
)

var (
	// ErrCorrupt reports a file that is damaged or that this package did not write.
	ErrCorrupt = journal.ErrCorrupt
	// ErrInUse reports a directory that another store has open, in this program or in another one.
	ErrInUse = errors.New("session directory is in use")
	// ErrTooLarge reports a change of 4 GiB or more.
	ErrTooLarge = errors.New("change is too large")
)

// Open opens the store in a directory.
//
// Parameters:
//   - directory: the path of the directory. The store creates it when it does not exist.
//
// Returns:
//   - *Store: the store. The caller has to close it.
//   - error: an [ErrInUse], an [ErrCorrupt], an error of the file system, or nil.
func Open(directory string) (*Store, error) {
	err := createDirectory(directory)
	if err != nil {
		return nil, fmt.Errorf("creating the session directory: %w", err)
	}

	lock, err := lockFile(filepath.Join(directory, lockName))
	if err != nil {
		return nil, err
	}

	store := &Store{
		lock: lock, journal: nil, opened: nil, sizes: map[string]int64{}, directory: directory, size: 0, live: 0,
		mu: sync.Mutex{}, seed: 0, closed: false,
	}

	err = store.open()
	if err != nil {
		_ = store.Close()

		return nil, err
	}

	return store, nil
}

// Apply stores a change. All of it is on the disk when the method returns without an error. After an error
// the store holds either the state before the change or the state after it, and can be used further.
//
// Parameters:
//   - save: the records to write, by key.
//   - remove: the keys of the records to delete. There need not be one for each key.
//
// Returns:
//   - error: an [ErrTooLarge], an [ErrCorrupt], an error of the file system, or nil.
func (s *Store) Apply(save map[string][]byte, remove []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errClosed()
	}

	if len(save) == 0 && len(remove) == 0 {
		return nil
	}

	if !journal.Fits(save, remove) {
		return ErrTooLarge
	}

	s.opened = nil

	if s.journal == nil {
		err := s.rewrite()
		if err != nil {
			return err
		}
	}

	err := s.write(s.seed.Append(nil, save, remove))
	if err != nil {
		return err
	}

	s.count(save, remove)

	if s.size > max(minCompaction, maxGarbage*s.live) {
		// The change is stored whether this works or not. If it does not, the next change tries again.
		_ = s.rewrite() //nolint:errcheck // The comment above says why.
	}

	return nil
}

// Close closes the store. Another one can open the directory then.
//
// Returns:
//   - error: an error of the file system, or nil.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.closed = true

	return errors.Join(s.closeJournal(), s.lock.Close())
}

// Load returns the records.
//
// Returns:
//   - map[string][]byte: the content of each record by its key.
//   - error: an [ErrCorrupt], an error of the file system, or nil.
func (s *Store) Load() (map[string][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, errClosed()
	}

	if records := s.opened; records != nil {
		s.opened = nil

		return records, nil
	}

	return s.read()
}

// closeJournal closes the journal. It has to be written anew before the next change.
//
// Returns:
//   - error: an error of the file system, or nil.
func (s *Store) closeJournal() error {
	if s.journal == nil {
		return nil
	}

	err := s.journal.Close()

	s.journal = nil

	if err != nil {
		return fmt.Errorf("closing the session file: %w", err)
	}

	return nil
}

// count notes the sizes of the records after a change.
//
// Parameters:
//   - save: the records that were written.
//   - remove: the keys of the records that were deleted.
func (s *Store) count(save map[string][]byte, remove []string) {
	for key, value := range save {
		size := journal.RecordSize(key, value)

		s.live += size - s.sizes[key]

		s.sizes[key] = size
	}

	for _, key := range remove {
		s.live -= s.sizes[key]
		delete(s.sizes, key)
	}
}

// open reads the journal and gets it ready for changes.
//
// Returns:
//   - error: an [ErrCorrupt], an error of the file system, or nil.
func (s *Store) open() error {
	// A crash can leave a new file that has not replaced the old one. Its messages must not stay around.
	err := os.Remove(filepath.Join(s.directory, newName))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("removing an unfinished session file: %w", err)
	}

	content, err := os.ReadFile(filepath.Join(s.directory, journalName))
	if errors.Is(err, fs.ErrNotExist) {
		return s.rewrite()
	}

	if err != nil {
		return fmt.Errorf("reading the session file: %w", err)
	}

	state, err := journal.Read(content)
	if err != nil {
		return err //nolint:wrapcheck // The error says what is wrong with the file.
	}

	s.size = int64(state.Size)
	s.seed = state.Seed
	s.opened = state.Records

	s.count(state.Records, nil)

	if state.Size < len(content) {
		// The last change was not written in full. A new file is the safe way to get rid of it.
		return s.rewrite()
	}

	return s.openJournal()
}

// openJournal opens the journal for changes.
//
// Returns:
//   - error: an error of the file system, or nil.
func (s *Store) openJournal() error {
	file, err := os.OpenFile(filepath.Join(s.directory, journalName), os.O_WRONLY|os.O_APPEND, fileMode)
	if err != nil {
		return fmt.Errorf("opening the session file: %w", err)
	}

	s.journal = file

	return nil
}

// read reads the intact part of the journal. All of it was on the disk, so a change that is not there or
// not complete is damage.
//
// Returns:
//   - map[string][]byte: the records.
//   - error: an [ErrCorrupt], an error of the file system, or nil.
func (s *Store) read() (map[string][]byte, error) {
	content, err := os.ReadFile(filepath.Join(s.directory, journalName))
	if err != nil {
		return nil, fmt.Errorf("reading the session file: %w", err)
	}

	state, err := journal.Read(content[:min(int64(len(content)), s.size)])
	if err != nil {
		return nil, err //nolint:wrapcheck // The error says what is wrong with the file.
	}

	if int64(state.Size) != s.size {
		return nil, fmt.Errorf("%w at byte %d", ErrCorrupt, state.Size)
	}

	return state.Records, nil
}

// rewrite replaces the journal by one that holds nothing but the records that count.
//
// Returns:
//   - error: an error of the file system, or nil. The old journal is then still in its place.
func (s *Store) rewrite() error {
	var (
		records map[string][]byte
		err     error
	)

	if s.size > 0 {
		records, err = s.read()
		if err != nil {
			return err
		}
	}

	content, seed := journal.New(records)
	path := filepath.Join(s.directory, newName)

	err = writeFile(path, content)
	if err != nil {
		return err
	}

	// Some systems replace a file only while nobody has it open.
	err = s.closeJournal()
	if err != nil {
		return err
	}

	err = os.Rename(path, filepath.Join(s.directory, journalName))
	if err != nil {
		return fmt.Errorf("replacing the session file: %w", err)
	}

	s.size = int64(len(content))
	s.seed = seed

	err = syncDirectory(s.directory)
	if err != nil {
		return fmt.Errorf("replacing the session file: %w", err)
	}

	return s.openJournal()
}

// write adds a frame to the journal.
//
// Parameters:
//   - frame: the frame.
//
// Returns:
//   - error: an error of the file system, or nil. After an error nobody knows what is in the file behind
//     its intact part, so the next change writes it anew.
func (s *Store) write(frame []byte) error {
	_, err := s.journal.Write(frame)
	if err == nil {
		err = s.journal.Sync()
	}

	if err != nil {
		_ = s.closeJournal() //nolint:errcheck // The first error says more.

		return fmt.Errorf("writing the session file: %w", err)
	}

	s.size += int64(len(frame))

	return nil
}

// errClosed returns the error of a store that is closed.
//
// Returns:
//   - error: an [fs.ErrClosed].
func errClosed() error {
	return fmt.Errorf("session store: %w", fs.ErrClosed)
}
