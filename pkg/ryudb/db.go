package ryudb

import (
	"errors"
	"os"
	"sync"

	"github.com/MonarchRyuzaki/ryu-db/internal/engine"
	"github.com/MonarchRyuzaki/ryu-db/internal/storage"
)

var (
	// ErrKeyNotFound is returned when a requested key does not exist or has been deleted.
	ErrKeyNotFound = storage.ErrKeyNotFound

	// ErrWriteConflict is returned when concurrent transactions conflict on the same key.
	ErrWriteConflict = storage.ErrWriteConflict

	// ErrDatabaseClosed is returned when an operation is attempted on a closed DB instance.
	ErrDatabaseClosed = errors.New("database is closed")

	// ErrTransactionClosed is returned when using a transaction after Commit or Rollback.
	ErrTransactionClosed = errors.New("transaction is already closed")

	// ErrEmptyKey is returned when an empty key is provided.
	ErrEmptyKey = errors.New("key cannot be empty")
)

// BatchEntry represents a single key-value mutation inside PutBatch.
type BatchEntry struct {
	Key   []byte
	Value []byte
}

// DB is the public embeddable API for RyuDB (4KB-paged B-Tree + Buffer Pool + MVCC + ARIES WAL).
type DB struct {
	mu         sync.RWMutex
	maintainMu sync.Mutex
	isClosed   bool
	options    Options
	tree       *storage.BTree
	txMgr      *storage.TransactionManager
	mvcc       *engine.DB
}

// Tx represents an explicit ACID MVCC transaction on a DB instance.
type Tx struct {
	db   *DB
	id   storage.TxnID
	mu   sync.Mutex
	done bool
}

// Open initializes or recovers a RyuDB database stored inside dirPath.
func Open(dirPath string, opts ...Option) (*DB, error) {
	options := DefaultOptions()
	for _, opt := range opts {
		opt(&options)
	}
	if options.TableName == "" {
		options.TableName = defaultTableName
	}

	if err := os.MkdirAll(dirPath, 0755); err != nil {
		return nil, err
	}

	tree, err := storage.NewBTree(options.TableName, dirPath)
	if err != nil {
		return nil, err
	}

	txMgr := storage.NewTransactionManager()
	mvcc := engine.NewDB(tree, txMgr)

	if options.CheckpointInterval > 0 {
		tree.StartCheckpointRoutine(options.CheckpointInterval)
	}
	if options.VacuumInterval > 0 {
		tree.StartVacuumRoutine(options.VacuumInterval, txMgr)
	}

	return &DB{
		options: options,
		tree:    tree,
		txMgr:   txMgr,
		mvcc:    mvcc,
	}, nil
}

func (db *DB) checkOpen() error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.isClosed {
		return ErrDatabaseClosed
	}
	return nil
}

// Begin starts an explicit MVCC transaction. Callers must finalize it with Commit or Rollback.
func (db *DB) Begin() (*Tx, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	return &Tx{
		db: db,
		id: db.txMgr.Begin(),
	}, nil
}

// Put writes or updates a single key-value pair in an auto-committed transaction.
func (db *DB) Put(key, value []byte) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := tx.Put(key, value); err != nil {
		return err
	}
	return tx.Commit()
}

// Get retrieves the latest committed value for key.
func (db *DB) Get(key []byte) ([]byte, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	val, err := tx.Get(key)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return val, nil
}

// Delete tombstones key in an auto-committed transaction, returning ErrKeyNotFound if absent.
func (db *DB) Delete(key []byte) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := tx.Delete(key); err != nil {
		return err
	}
	return tx.Commit()
}

// PutBatch atomically applies all entries inside a single ACID MVCC transaction.
func (db *DB) PutBatch(entries []BatchEntry) error {
	if len(entries) == 0 {
		return nil
	}
	for _, entry := range entries {
		if len(entry.Key) == 0 {
			return ErrEmptyKey
		}
	}

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	for _, entry := range entries {
		if err := tx.Put(entry.Key, entry.Value); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Keys returns all live, committed user keys in lexicographical order.
func (db *DB) Keys() ([]string, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	keys, err := db.mvcc.Keys(tx.id)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return keys, nil
}

// Compact runs MVCC tombstone/version reclamation (Vacuum) followed by an ARIES WAL checkpoint.
func (db *DB) Compact() error {
	if err := db.checkOpen(); err != nil {
		return err
	}

	db.maintainMu.Lock()
	defer db.maintainMu.Unlock()

	if err := db.checkOpen(); err != nil {
		return err
	}

	if err := db.tree.Vacuum(db.txMgr); err != nil {
		return err
	}
	return db.tree.Checkpoint()
}

// Close stops background maintenance routines, flushes dirty pages, and closes files cleanly.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.isClosed {
		db.mu.Unlock()
		return nil
	}
	db.isClosed = true
	db.mu.Unlock()

	return db.tree.Close()
}

// Put stages a write inside the transaction.
func (tx *Tx) Put(key, value []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.done {
		return ErrTransactionClosed
	}
	if err := tx.db.checkOpen(); err != nil {
		return err
	}

	if err := tx.db.mvcc.Set(tx.id, string(key), string(value)); err != nil {
		if errors.Is(err, ErrWriteConflict) {
			// internal/engine.DB already rolled back the transaction on write-write conflict.
			tx.done = true
		}
		return err
	}
	return nil
}

// Get reads the latest version of key visible in this transaction's MVCC snapshot.
func (tx *Tx) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.done {
		return nil, ErrTransactionClosed
	}
	if err := tx.db.checkOpen(); err != nil {
		return nil, err
	}

	val, err := tx.db.mvcc.Get(tx.id, string(key))
	if err != nil {
		return nil, err
	}
	return []byte(val), nil
}

// Delete deletes key inside the transaction, returning ErrKeyNotFound if it does not exist in view.
func (tx *Tx) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.done {
		return ErrTransactionClosed
	}
	if err := tx.db.checkOpen(); err != nil {
		return err
	}

	if _, err := tx.db.mvcc.Get(tx.id, string(key)); err != nil {
		return err
	}

	if err := tx.db.mvcc.Delete(tx.id, string(key)); err != nil {
		if errors.Is(err, ErrWriteConflict) {
			tx.done = true
		}
		return err
	}
	return nil
}

// Commit finalizes all mutations made in the transaction.
func (tx *Tx) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.done {
		return ErrTransactionClosed
	}
	if err := tx.db.checkOpen(); err != nil {
		return err
	}

	tx.done = true
	return tx.db.mvcc.Commit(tx.id)
}

// Rollback aborts the transaction and undoes its uncommitted mutations.
// Calling Rollback after Commit or an earlier Rollback/conflict abort is a safe no-op.
func (tx *Tx) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.done {
		return nil
	}
	if err := tx.db.checkOpen(); err != nil {
		return err
	}

	tx.done = true
	return tx.db.mvcc.Rollback(tx.id)
}
