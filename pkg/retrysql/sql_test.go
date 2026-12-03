package retrysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
	sqlretry "github.com/tx0tx/retry/pkg/retrysql"
)

// stateError is what a Postgres driver's error looks like to this package.
type stateError struct{ state string }

func (e *stateError) Error() string    { return "db error " + e.state }
func (e *stateError) SQLState() string { return e.state }

// fake is a database/sql driver that records transaction outcomes and fails commits on demand.
type fake struct {
	mu          sync.Mutex
	begins      int
	commits     int
	rollbacks   int
	commitErrs  []error
	rollbackErr error
}

func (f *fake) Open(string) (driver.Conn, error) { return &conn{f}, nil }

type conn struct{ f *fake }

func (c *conn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *conn) Close() error                        { return nil }
func (c *conn) Begin() (driver.Tx, error) {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	c.f.begins++
	return &tx{c.f}, nil
}

type tx struct{ f *fake }

func (t *tx) Commit() error {
	t.f.mu.Lock()
	defer t.f.mu.Unlock()
	t.f.commits++
	if len(t.f.commitErrs) > 0 {
		err := t.f.commitErrs[0]
		t.f.commitErrs = t.f.commitErrs[1:]
		return err
	}
	return nil
}

func (t *tx) Rollback() error {
	t.f.mu.Lock()
	defer t.f.mu.Unlock()
	t.f.rollbacks++
	return t.f.rollbackErr
}

var driverSeq atomic.Int32

func open(t *testing.T, f *fake) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("fake-%d", driverSeq.Add(1))
	sql.Register(name, f)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func pipeline(t *testing.T) *resilience.Pipeline {
	t.Helper()
	s := retry.Must(retry.New(retry.WithBackoff(backoff.Constant(time.Millisecond)), retry.WithBudget(budget.Unlimited())))
	return resilience.Must(resilience.New(s))
}

func TestSerializationFailureInFnRerunsTheWholeTransaction(t *testing.T) {
	f := &fake{}
	db := open(t, f)
	runs := 0
	err := sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error {
		runs++
		if runs == 1 {
			return fmt.Errorf("update: %w", &stateError{"40001"})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if runs != 2 || f.begins != 2 || f.rollbacks != 1 || f.commits != 1 {
		t.Errorf("runs=%d begins=%d rollbacks=%d commits=%d, want 2 2 1 1", runs, f.begins, f.rollbacks, f.commits)
	}
}

func TestDeadlockAtCommitIsRetried(t *testing.T) {
	f := &fake{commitErrs: []error{&stateError{"40P01"}}}
	db := open(t, f)
	runs := 0
	err := sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error { runs++; return nil })
	if err != nil || runs != 2 || f.commits != 2 {
		t.Errorf("err=%v runs=%d commits=%d, want nil 2 2", err, runs, f.commits)
	}
}

func TestOtherErrorsAreNotRetriedAndRollBack(t *testing.T) {
	for _, state := range []string{"23505", "42P01", "57014", ""} {
		t.Run("sqlstate "+state, func(t *testing.T) {
			f := &fake{}
			db := open(t, f)
			runs := 0
			boom := &stateError{state}
			err := sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error { runs++; return boom })
			if !errors.Is(err, boom) || runs != 1 || f.rollbacks != 1 || f.commits != 0 {
				t.Errorf("err=%v runs=%d rollbacks=%d commits=%d, want boom 1 1 0", err, runs, f.rollbacks, f.commits)
			}
		})
	}
}

func TestUnclassifiedCommitFailureIsNotRetried(t *testing.T) {
	f := &fake{commitErrs: []error{errors.New("connection lost: commit outcome unknown")}}
	db := open(t, f)
	runs := 0
	err := sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error { runs++; return nil })
	if err == nil || runs != 1 {
		t.Errorf("err=%v runs=%d, want an error after a single run: the commit may have happened", err, runs)
	}
}

func TestRetriesStopAtMaxAttemptsWithTheLastError(t *testing.T) {
	f := &fake{}
	db := open(t, f)
	runs := 0
	err := sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error {
		runs++
		return &stateError{"40001"}
	})
	var se *stateError
	if !errors.As(err, &se) || !errors.Is(err, retry.ErrMaxAttempts) || runs != 3 {
		t.Errorf("err=%v runs=%d, want a max-attempts error wrapping the 40001 after 3 runs", err, runs)
	}
}

func TestPanicInFnRollsBackAndPropagates(t *testing.T) {
	f := &fake{}
	db := open(t, f)
	defer func() {
		if r := recover(); r != "kaboom" || f.rollbacks != 1 {
			t.Errorf("recovered %v with %d rollbacks, want kaboom and 1", r, f.rollbacks)
		}
	}()
	_ = sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error { panic("kaboom") })
}

func TestRollbackFailureIsJoinedToTheCause(t *testing.T) {
	rb := errors.New("rollback failed")
	f := &fake{rollbackErr: rb}
	db := open(t, f)
	cause := errors.New("cause")
	err := sqlretry.Tx(t.Context(), db, pipeline(t), nil, func(context.Context, *sql.Tx) error { return cause })
	if !errors.Is(err, cause) || !errors.Is(err, rb) {
		t.Errorf("err = %v, want both the cause and the rollback error", err)
	}
}

func TestClassifyAndRetryable(t *testing.T) {
	if !sqlretry.Retryable(fmt.Errorf("wrapped: %w", &stateError{"40001"})) || sqlretry.Retryable(&stateError{"23505"}) ||
		sqlretry.Retryable(nil) || sqlretry.Retryable(errors.New("x")) {
		t.Error("Retryable misjudged a case")
	}
	if got := sqlretry.Classify(&stateError{"40P01"}); got.Class.String() != "transient" {
		t.Errorf("Classify(40P01) = %v, want transient", got)
	}
	if got := sqlretry.Classify(context.Canceled); got.Class.String() != "permanent" {
		t.Errorf("Classify(Canceled) = %v, want the default's permanent", got)
	}
}
