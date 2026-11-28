package store

import "errors"

// ErrAlreadyTerminal is returned when a terminal state transition is attempted
// on an execution that has already reached a terminal state. Under at-least-once
// delivery a result may arrive more than once (e.g. a worker retry after a
// transient network failure), so the guarded UPDATE correctly matches zero rows.
// This is not a data-corruption failure: the recorded outcome is preserved and
// the duplicate must be treated as idempotently accepted rather than retried.
var ErrAlreadyTerminal = errors.New("execution already in a terminal state")
