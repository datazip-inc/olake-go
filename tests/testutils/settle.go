package testutils

import (
	"context"
	"testing"
)

// SourceSettleFn blocks until the changes committed to a source are readable by a sync.
type SourceSettleFn func(ctx context.Context, t *testing.T)

type settleBatchKey struct{}

// BatchSourceOperations runs operations with a context that lets a driver's ExecuteQuery defer its
// settle (see DeferSourceSettle), then runs the last deferred settle once: N tables, one wait.
func BatchSourceOperations(ctx context.Context, t *testing.T, operations func(ctx context.Context)) {
	t.Helper()
	var settle SourceSettleFn
	operations(context.WithValue(ctx, settleBatchKey{}, &settle))
	if settle != nil {
		settle(ctx, t)
	}
}

// DeferSourceSettle hands settle to ctx's batch and reports true. Outside a batch it reports false and
// the caller settles on its own. The settle must cover every change committed before it runs.
func DeferSourceSettle(ctx context.Context, settle SourceSettleFn) bool {
	batch, ok := ctx.Value(settleBatchKey{}).(*SourceSettleFn)
	if ok {
		*batch = settle
	}
	return ok
}
