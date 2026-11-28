# RyuDB : An ACID-Compliant, MVCC Transactional Database

> **Hello!** 👋 This is an educational project born out of pure curiosity. While reading the excellent book *Database Internals* by Alex Petrov, I wanted to truly understand how the lowest physical layers of a database work under the hood. 

What started as an attempt to write separate, isolated implementations of different concepts (like a B-Tree, a Buffer Pool, and a WAL) accidentally evolved and wired itself together into a cohesive, fully functional database engine built entirely from scratch in Go. 

This project is purely a personal learning sandbox. However, by strictly adhering to database theory, the engine surprisingly achieves robust ACID compliance, lock-free MVCC isolation, and ARIES Crash Recovery.

## 🚀 Features

- **Disk-Backed B-Tree**: A persistent B-Tree structure where data is stored in fixed 4KB pages.
- **Overflow Pages**: Automatically chunks massive payloads (like 10KB+ JSON objects) across linked overflow pages on disk.
- **Page-Level Latching (Latch Crabbing)**: Highly concurrent `sync.RWMutex` locking mechanism that allows hundreds of goroutines to traverse and mutate the tree simultaneously without global locks.
- **Zero-Copy Deserialization**: `Find` operations execute with exactly **0 memory allocations** (`1 alloc/op` due to testing overhead), preventing Garbage Collector pauses.
- **Buffer Pool Manager**: Intelligent memory caching layer that prevents thrashing the physical disk.
- **Background Vacuuming**: Deletions use *Tombstones*. A background goroutine periodically runs a Depth-First Search (DFS) Latch Crabbing traversal to drop tombstones and rewrite pages.
- **O(1) Space Reclamation**: Freed pages and dead overflow chains are instantly pushed to a persistent Free Page Stack (tracked by the `MetaPage`) and immediately reused during the next allocation, preventing disk bloat.
- **ACID Transactions**: Full `BEGIN`, `COMMIT`, and `ROLLBACK` support providing strictly serializable isolation. Write-Write conflicts are instantly aborted without deadlocks.
- **MVCC (Multi-Version Concurrency Control)**: Append-only multi-versioned key generation (`[UserKey]\x00[TxID]`) to guarantee Snapshot Isolation for lock-free reads.
- **Write-Ahead Logging (WAL)**: Custom physiological logging mechanism utilizing raw byte offsets for continuous disk syncing without blocking page evictions.
- **ARIES Recovery System**: Full implementation of the ARIES protocol including Fuzzy Checkpointing, Analysis, Undo/Redo (Repeating History), and Compensation Log Records (CLRs). Guarantees absolute ACID durability and zero data loss against sudden power failures.

## ⚡ Performance 

The engine was heavily benchmarked on an AMD Ryzen 5 processor. The table below illustrates the raw speeds of the Phase 1 in-memory structure versus the Phase 2 implementation, which includes full MVCC Transaction Isolation and absolute ARIES WAL durability.

| Operation | Phase 1 (No MVCC/WAL) | Phase 2 (Full MVCC & ARIES WAL) | Difference |
| :--- | :--- | :--- | :--- |
| **Reads (Find)** | `2,060 ns/op` (2.0 µs) | `2,112 ns/op` (2.1 µs) | **Identical!** (No read penalty) |
| **Sequential Writes** | `16,927 ns/op` (0.01 ms)| `2,834,512 ns/op` (2.8 ms)| **~167x Slower** |
| **Random Writes** | `10,963 ns/op` (0.01 ms)| `2,623,984 ns/op` (2.6 ms)| **~239x Slower** |
| **Parallel Read/Write**| `1,882 ns/op` (1.8 µs) | `5,038,702 ns/op` (5.0 ms)| **~2600x Slower** |
| **E-Commerce Workload**| `3,913 ns/op` (3.9 µs) | `1,734,126 ns/op` (1.7 ms)| **~440x Slower** |

### ⚖️ The ACID Tradeoff
Seeing writes go from microseconds to milliseconds might look like a massive regression at first glance, but **this is exactly what we expect from a real database!** 

In Phase 1, a "write" was basically just throwing bytes into a cached memory page. In Phase 2, every single write must:
1. **Acquire a Transaction ID** globally from the `TransactionManager`.
2. **Serialize an ARIES Log Record** representing the physical undo/redo operation.
3. **Fsync to Disk:** Most importantly, we execute a raw `fsync()` system call to flush the Write-Ahead Log to the physical hard drive platter to guarantee data survives sudden power failures.
4. **Build MVCC Keys:** Generating multi-versioned timestamps (`[UserKey]\x00[TxID]`) so other transactions can read older versions safely.

We successfully traded raw, dangerous speed for absolute **ACID Durability** (crash-proofing) and **Serializable Isolation** (safe concurrency), precisely replicating the behavior of production databases like PostgreSQL and MySQL.

**The incredible win:** Despite having to navigate complex MVCC timestamps, reconstruct older versions of keys, and interact with the `TransactionManager` visibility map, our reads stayed at **2.1 microseconds**! This proves our Zero-Copy Deserialization and Buffer Pool caching mechanisms are flawlessly holding up under the heavy weight of MVCC!

> 📖 **Read the Case Study:** Check out [res/High Allocs Case Study.md](./res/High%20Allocs%20Case%20Study.md) to see how we dropped read allocations from 237 down to 1 using Go Escape Analysis!

## 💻 Interactive CLI (REPL)

You can interact directly with the storage engine using the built-in KV-store REPL. 

### Starting the CLI
```bash
go run ./cmd/db/main.go
```

### Starting the Database
```bash
go run server.go
```

### Commands
Once the database initializes, you can execute raw physical commands or start full ACID transactions:

```text
db> BEGIN
OK

db> SET user_1 "John Doe"
OK

db> GET user_1
"John Doe"

db> COMMIT
OK

db> EXIT
Shutting down database...
```

*(Note: The background Vacuum process gracefully respects active `min_active_txid` before cleaning up old MVCC versions or tombstones).*

## 📦 Using RyuDB as an Embedded Go Library (`pkg/ryudb`)

In addition to the standalone REPL/server, RyuDB exports a thread-safe Go library package (`github.com/MonarchRyuzaki/ryu-db/pkg/ryudb`):

```bash
go get github.com/MonarchRyuzaki/ryu-db
```

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/MonarchRyuzaki/ryu-db/pkg/ryudb"
)

func main() {
	db, err := ryudb.Open("./data",
		ryudb.WithCheckpointInterval(30*time.Second),
		ryudb.WithVacuumInterval(10*time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_ = db.Put([]byte("user:1"), []byte("Alice"))
	val, _ := db.Get([]byte("user:1"))
	fmt.Printf("Got: %s\n", val)

	// Explicit MVCC transaction with rollback / conflict safety
	tx, _ := db.Begin()
	defer tx.Rollback()
	_ = tx.Put([]byte("acct"), []byte("200"))
	_ = tx.Commit()
}
```

## 🔌 Alternative Usage: Run RyuDB over Redis Protocol via PolyKV

Want to connect to RyuDB using standard `redis-cli`, run Redis-style `MULTI` / `EXEC` / `DISCARD` and interactive `BEGIN` / `COMMIT` / `ROLLBACK` over RESP v2, or benchmark it directly against a Bitcask engine ([BigCat](https://github.com/MonarchRyuzaki/bigcat))?

**[PolyKV](https://github.com/MonarchRyuzaki/polykv)** wraps RyuDB and BigCat behind a single swappable RESP v2 server:

```bash
# 1. Clone and build PolyKV
git clone https://github.com/MonarchRyuzaki/polykv.git
cd polykv
go build -o bin/polykv ./cmd/polykv

# 2. Start PolyKV using RyuDB (ARIES WAL + MVCC B-Tree)
./bin/polykv -engine=ryudb -port=6380 -dir=./data-ryudb

# 3. Connect with redis-cli
redis-cli -p 6380
127.0.0.1:6380> ENGINE
"ryudb"
127.0.0.1:6380> BEGIN
OK
127.0.0.1:6380> SET acct "200"
OK
127.0.0.1:6380> COMMIT
OK
127.0.0.1:6380> COMPACT
OK
```

> Check [PolyKV Benchmarks](https://github.com/MonarchRyuzaki/polykv/blob/main/docs/BENCHMARKS.md) to see head-to-head throughput, latency, cold startup, and ACID tradeoffs between RyuDB and BigCat.

## 📚 Architecture Deep-Dives
If you want to learn more about how the internals of this database work, read the detailed architectural design documents:
- [Mutation & Vacuum Architecture](./docs/mutation_and_vacuum_plan.md)
- [Zero-Copy Optimization Case Study](./res/High%20Allocs%20Case%20Study.md)
- [Transaction & MVCC Architecture](./docs/transaction_architecture_plan.md)
- [WAL & ARIES Recovery Architecture](./docs/wal_and_recovery_plan.md)
- [ARIES Meta Page Bug Fix](./docs/aries_meta_page_recovery_bug.md)
- [Phase 2 MVCC & ARIES Critical Bug Fixes](./docs/phase2_mvcc_aries_fixes.md)
