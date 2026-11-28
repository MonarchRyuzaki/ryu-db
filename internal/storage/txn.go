package storage

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"
)

var lastGeneratedTxID atomic.Uint64

const TXN_RUNNING = 0
const TXN_COMMITED = 1
const TXN_ROLLINGBACK = 2
const TXN_ROLLEDBACK = 3

type TxnID uint64
type TxnStatus uint8

type TransactionManager struct {
	txnTable map[TxnID]TxnStatus
	lsnTable map[TxnID]uint64

	txnMu sync.Mutex
}

func NewTransactionManager() *TransactionManager {
	return &TransactionManager{
		txnTable: make(map[TxnID]TxnStatus),
		lsnTable: make(map[TxnID]uint64),
	}
}

func (t *TransactionManager) SetStatus(txid TxnID, status TxnStatus) {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	t.txnTable[txid] = status
}

func (t *TransactionManager) SetLastLSN(txid TxnID, lsn uint64) {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	t.lsnTable[txid] = lsn
}

func (t *TransactionManager) GetLastLSN(txid TxnID) uint64 {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	return t.lsnTable[txid]
}

func (t *TransactionManager) GetStatus(txid TxnID) TxnStatus {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	if status, exists := t.txnTable[txid]; exists {
		return status
	}
	return TXN_COMMITED
}

func (t *TransactionManager) Begin() TxnID {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	txId := GenerateTxID()
	t.txnTable[txId] = TXN_RUNNING
	return txId
}

func (t *TransactionManager) Commit(txid TxnID) {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	t.txnTable[txid] = TXN_COMMITED
}

func (t *TransactionManager) Rollback(txid TxnID) {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()
	t.txnTable[txid] = TXN_ROLLEDBACK
}

func (t *TransactionManager) GetMinActiveTxID() TxnID {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()

	var minTxID TxnID = ^TxnID(0) // math.MaxUint64 equivalent
	for txid, status := range t.txnTable {
		if status == TXN_RUNNING {
			if txid < minTxID {
				minTxID = txid
			}
		}
	}
	return minTxID
}

func (t *TransactionManager) PruneTables(minActive TxnID) {
	t.txnMu.Lock()
	defer t.txnMu.Unlock()

	for txid, status := range t.txnTable {
		if status != TXN_RUNNING && txid < minActive {
			delete(t.txnTable, txid)
			delete(t.lsnTable, txid)
		}
	}
}

// AdvanceMinTxID ensures subsequent GenerateTxID calls yield strictly greater IDs than minID.
func AdvanceMinTxID(minID TxnID) {
	target := uint64(minID)
	for {
		prev := lastGeneratedTxID.Load()
		if prev >= target {
			return
		}
		if lastGeneratedTxID.CompareAndSwap(prev, target) {
			return
		}
	}
}

// GenerateTxID generates a strictly monotonically increasing Transaction ID.
func GenerateTxID() TxnID {
	now := uint64(time.Now().UnixNano())
	for {
		prev := lastGeneratedTxID.Load()
		next := now
		if next <= prev {
			next = prev + 1
		}
		if lastGeneratedTxID.CompareAndSwap(prev, next) {
			return TxnID(next)
		}
	}
}

// BuildMVCCKey formats the key as: [UserKey] + [\x00] + [8-byte BigEndian TxID]
func BuildMVCCKey(key []byte, txID uint64) []byte {
	mvccKey := make([]byte, len(key)+9)
	copy(mvccKey, key)
	mvccKey[len(key)] = 0x00
	binary.BigEndian.PutUint64(mvccKey[len(key)+1:], txID)
	return mvccKey
}

// ExtractMVCCKey extracts the original UserKey and TxID from a concatenated MVCC key.
func ExtractMVCCKey(mvccKey []byte) (userKey []byte, txID TxnID) {
	if len(mvccKey) < 9 {
		return mvccKey, 0
	}
	if mvccKey[len(mvccKey)-9] != 0x00 {
		return mvccKey, 0
	}
	userKey = mvccKey[:len(mvccKey)-9]
	txID = TxnID(binary.BigEndian.Uint64(mvccKey[len(mvccKey)-8:]))
	return userKey, txID
}
