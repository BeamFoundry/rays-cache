package repo

import (
	"context"
	"time"

	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const defaultPostCommitTimeout = 10 * time.Second

// CacheTransactionProvider coordinates repository cache reads and post-commit cache
// mutations/invalidations with a Rays [TransactionManager] via [TransactionManager.AfterCommit].
type CacheTransactionProvider struct {
	txManager TransactionManager
	onError   func(context.Context, Error)
}

// NewCacheTransactionProvider creates a [CacheTransactionProvider] backed by txManager.
func NewCacheTransactionProvider(txManager TransactionManager) *CacheTransactionProvider {
	return &CacheTransactionProvider{
		txManager: txManager,
	}
}

// SetErrorHandler registers a callback invoked when a deferred post-commit cache operation fails.
// When an error handler is installed, it handles reporting so the hook returns nil to
// [TransactionManager] without duplicate logging. When nil, the error is returned to
// [TransactionManager]'s post-commit hook error logger.
func (p *CacheTransactionProvider) SetErrorHandler(fn func(context.Context, Error)) {
	p.onError = fn
}

// ShouldBypassRead returns true when a Rays transaction is active on the current goroutine
// and txAware caching is enabled, ensuring reads observe DB transaction isolation.
func (p *CacheTransactionProvider) ShouldBypassRead(txAware bool) bool {
	return txAware && p != nil && p.txManager != nil && p.txManager.IsActive()
}

// DeferOrRun executes fn immediately when no transaction is active (or txAware is false).
// When a transaction is active, it registers fn via [TransactionManager.AfterCommit] so cache
// updates execute in FIFO order strictly after every enlisted backing [TransactionProvider]
// has committed and ended, and are discarded if the transaction fails or rolls back.
// The captured context is detached from request cancellation via [context.WithoutCancel]
// (preserving values such as trace spans) and bounded by [defaultPostCommitTimeout] when
// the hook executes so client disconnects cannot abort post-commit cache invalidation while
// stalled backends cannot block transaction cleanup indefinitely.
//
//nolint:revive // flag-parameter: txAware mirrors repository Cacheable TxAware setting
func (p *CacheTransactionProvider) DeferOrRun(ctx context.Context, txAware bool, fn func(context.Context) Error) Error {
	if !txAware || p == nil || p.txManager == nil || !p.txManager.IsActive() {
		return fn(ctx)
	}
	detachedCtx := context.WithoutCancel(ctx)
	return p.txManager.AfterCommit(func() Error {
		postCommitCtx, cancel := context.WithTimeout(detachedCtx, defaultPostCommitTimeout)
		defer cancel()
		if err := fn(postCommitCtx); err != nil {
			if p.onError != nil {
				p.onError(postCommitCtx, err)
				return nil
			}
			return err
		}
		return nil
	})
}
