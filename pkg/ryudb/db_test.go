package ryudb

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestOpenPutGetDeleteReopen(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if _, err := db.Get([]byte("missing")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound for missing key, got: %v", err)
	}

	if err := db.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put k1 failed: %v", err)
	}
	if err := db.Put([]byte("k1"), []byte("v2")); err != nil {
		t.Fatalf("Put k1 overwrite failed: %v", err)
	}

	got, err := db.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("Get k1 failed: %v", err)
	}
	if !bytes.Equal(got, []byte("v2")) {
		t.Fatalf("expected v2, got %q", got)
	}

	largeVal := bytes.Repeat([]byte("A"), 2500)
	if err := db.Put([]byte("large"), largeVal); err != nil {
		t.Fatalf("Put large failed: %v", err)
	}
	gotLarge, err := db.Get([]byte("large"))
	if err != nil || !bytes.Equal(gotLarge, largeVal) {
		t.Fatalf("Get large mismatch: err=%v len=%d", err, len(gotLarge))
	}

	if err := db.Delete([]byte("k1")); err != nil {
		t.Fatalf("Delete k1 failed: %v", err)
	}
	if _, err := db.Get([]byte("k1")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound after delete, got: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify durability via ARIES recovery
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("Reopen failed: %v", err)
	}
	defer db2.Close()

	if _, err := db2.Get([]byte("k1")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected k1 deleted after reopen, got: %v", err)
	}
	gotLarge, err = db2.Get([]byte("large"))
	if err != nil || !bytes.Equal(gotLarge, largeVal) {
		t.Fatalf("expected large value persisted after reopen, got len=%d err=%v", len(gotLarge), err)
	}
}

func TestDeleteMissingReturnsErrKeyNotFound(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.Delete([]byte("never-existed")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got: %v", err)
	}
}

func TestKeysAndCompact(t *testing.T) {
	db, err := Open(t.TempDir(), WithTableName("custom_store"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.Put([]byte("beta"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("alpha"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("alpha"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("gamma"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("beta")); err != nil {
		t.Fatal(err)
	}

	keys, err := db.Keys()
	if err != nil {
		t.Fatalf("Keys failed: %v", err)
	}
	want := []string{"alpha", "gamma"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("expected keys %v, got %v", want, keys)
	}

	if err := db.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	val, err := db.Get([]byte("alpha"))
	if err != nil || !bytes.Equal(val, []byte("2")) {
		t.Fatalf("expected alpha=2 after Compact, got %q err=%v", val, err)
	}
	keysAfter, err := db.Keys()
	if err != nil || !reflect.DeepEqual(keysAfter, want) {
		t.Fatalf("expected keys %v after Compact, got %v (err=%v)", want, keysAfter, err)
	}
}

func TestPutBatchAtomicAndValidation(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	err = db.PutBatch([]BatchEntry{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: nil, Value: []byte("bad")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got: %v", err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("invalid batch must not write earlier keys, got err=%v", err)
	}

	err = db.PutBatch([]BatchEntry{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
	})
	if err != nil {
		t.Fatalf("PutBatch failed: %v", err)
	}

	keys, err := db.Keys()
	if err != nil || !reflect.DeepEqual(keys, []string{"a", "b"}) {
		t.Fatalf("expected [a b], got %v (err=%v)", keys, err)
	}
}

func TestTxCommitRollbackAndConflict(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.Put([]byte("acct"), []byte("100")); err != nil {
		t.Fatal(err)
	}

	// Explicit rollback undoes writes cleanly
	txAbort, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := txAbort.Put([]byte("acct"), []byte("999")); err != nil {
		t.Fatal(err)
	}
	if err := txAbort.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if err := txAbort.Rollback(); err != nil {
		t.Fatalf("idempotent Rollback should return nil, got: %v", err)
	}
	if err := txAbort.Commit(); !errors.Is(err, ErrTransactionClosed) {
		t.Fatalf("expected ErrTransactionClosed after Rollback, got: %v", err)
	}

	val, err := db.Get([]byte("acct"))
	if err != nil || !bytes.Equal(val, []byte("100")) {
		t.Fatalf("expected acct=100 after rollback, got %q err=%v", val, err)
	}

	// Write-write conflict marks tx done cleanly so defer Rollback is a safe no-op
	tx1, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx1.Rollback()

	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Rollback()

	if err := tx1.Put([]byte("acct"), []byte("200")); err != nil {
		t.Fatalf("tx1 Put failed: %v", err)
	}
	if err := tx2.Put([]byte("acct"), []byte("300")); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("expected ErrWriteConflict on tx2, got: %v", err)
	}
	if err := tx2.Commit(); !errors.Is(err, ErrTransactionClosed) {
		t.Fatalf("expected ErrTransactionClosed after conflict rollback, got: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit failed: %v", err)
	}

	val, err = db.Get([]byte("acct"))
	if err != nil || !bytes.Equal(val, []byte("200")) {
		t.Fatalf("expected acct=200 from winning tx1, got %q err=%v", val, err)
	}
}

func TestBackgroundRoutinesAndCloseLifecycle(t *testing.T) {
	dir := t.TempDir()
	for cycle := 0; cycle < 3; cycle++ {
		db, err := Open(dir,
			WithCheckpointInterval(15*time.Millisecond),
			WithVacuumInterval(15*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("cycle %d Open failed: %v", cycle, err)
		}

		for i := 0; i < 10; i++ {
			if err := db.Put([]byte("hot"), []byte{byte('a' + i)}); err != nil {
				t.Fatalf("cycle %d Put failed: %v", cycle, err)
			}
		}
		time.Sleep(35 * time.Millisecond)

		if err := db.Close(); err != nil {
			t.Fatalf("cycle %d Close failed: %v", cycle, err)
		}
		// Idempotent Close
		if err := db.Close(); err != nil {
			t.Fatalf("cycle %d second Close failed: %v", cycle, err)
		}
	}
}

func TestOperationsAfterClose(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if err := db.Put([]byte("k"), []byte("v")); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Put after close: %v", err)
	}
	if _, err := db.Get([]byte("k")); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Get after close: %v", err)
	}
	if err := db.Delete([]byte("k")); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Delete after close: %v", err)
	}
	if _, err := db.Keys(); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Keys after close: %v", err)
	}
	if err := db.Compact(); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Compact after close: %v", err)
	}
	if _, err := db.Begin(); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Begin after close: %v", err)
	}
}
