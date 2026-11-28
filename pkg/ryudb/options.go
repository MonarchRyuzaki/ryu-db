package ryudb

import "time"

const defaultTableName = "ryudb"

// Options configures a RyuDB instance opened via Open.
type Options struct {
	// TableName controls the base filename (<TableName>.db / <TableName>.wal) inside DirPath.
	TableName string

	// CheckpointInterval configures periodic fuzzy ARIES WAL checkpoints.
	// Values <= 0 disable the background checkpoint routine.
	CheckpointInterval time.Duration

	// VacuumInterval configures periodic MVCC garbage collection sweeps.
	// Values <= 0 disable the background vacuum routine.
	VacuumInterval time.Duration
}

// Option is a functional configuration helper for RyuDB.
type Option func(*Options)

// DefaultOptions returns sensible library defaults for embedding RyuDB.
func DefaultOptions() Options {
	return Options{
		TableName: defaultTableName,
	}
}

// WithTableName sets the physical file prefix inside the data directory.
func WithTableName(name string) Option {
	return func(o *Options) {
		if name != "" {
			o.TableName = name
		}
	}
}

// WithCheckpointInterval enables periodic background WAL checkpoints.
func WithCheckpointInterval(interval time.Duration) Option {
	return func(o *Options) {
		o.CheckpointInterval = interval
	}
}

// WithVacuumInterval enables periodic background MVCC garbage collection.
func WithVacuumInterval(interval time.Duration) Option {
	return func(o *Options) {
		o.VacuumInterval = interval
	}
}
