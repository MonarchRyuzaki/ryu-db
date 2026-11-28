package storage

import "errors"

var (
	// ErrKeyNotFound is returned when a requested key does not exist or has been tombstoned.
	ErrKeyNotFound = errors.New("key not found")

	// ErrWriteConflict is returned when MVCC first-updater-wins detects an active or newer conflicting transaction.
	ErrWriteConflict = errors.New("write-write conflict")
)
