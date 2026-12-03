// Package sqlretry runs database/sql transactions through a resilience pipeline, repeating the whole
// transaction when the database aborts it for a reason that a retry resolves: a serialization failure
// (SQLSTATE 40001) or a deadlock (40P01).
//
// The package does not import a driver. It finds the SQLSTATE through the optional method
//
//	SQLState() string
//
// which pgx (pgconn.PgError) and other drivers implement on their error types.
package retrysql

import (
	"context"
	"database/sql"
	"errors"

	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

// SQLSTATE values of a transaction the database rolled back and that is safe to run again.
const (
	StateSerializationFailure = "40001"
	StateDeadlockDetected     = "40P01"
)

// Beginner starts transactions; both *sql.DB and *sql.Conn satisfy it.
type Beginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

type sqlStater interface {
	error
	SQLState() string
}

// Retryable reports whether err carries a SQLSTATE that says the transaction can be run again.
func Retryable(err error) bool {
	if st, ok := errors.AsType[sqlStater](err); ok {
		switch st.SQLState() {
		case StateSerializationFailure, StateDeadlockDetected:
			return true
		}
	}
	return false
}

// Classify is a failure.Classifier for use with retry.WithClassifier: serialization failures and deadlocks
// are Transient, everything else is left to failure.Default.
func Classify(err error) failure.Advice {
	if Retryable(err) {
		return failure.Advice{Class: failure.ClassTransient}
	}
	return failure.Default(err)
}

// Tx runs fn inside a transaction through p: it begins, calls fn, and commits, and on an error rolls back.
// When the failure is Retryable the pipeline may run the whole thing again, so fn must be safe to repeat and
// must not keep results from an earlier attempt. Any other error is returned as is and stops the retry
// stage, including a failed commit with an unknown outcome. A panic in fn rolls back and propagates.
func Tx(ctx context.Context, db Beginner, p *resilience.Pipeline, opts *sql.TxOptions,
	fn func(ctx context.Context, tx *sql.Tx) error,
) error {
	return p.Run(ctx, func(ctx context.Context) error {
		return mark(once(ctx, db, opts, fn))
	})
}

func once(ctx context.Context, db Beginner, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback() //nolint:errcheck // already panicking; the panic is the error that matters
			panic(r)
		}
	}()
	if err := fn(ctx, tx); err != nil { //nolint:govet // the earlier err is not in scope here
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			return errors.Join(err, rbErr)
		}
		return err
	}
	return tx.Commit() //nolint:wrapcheck // the driver error is what callers match on
}

func mark(err error) error {
	if err != nil && Retryable(err) {
		return failure.Transient(err)
	}
	return err
}
