package repo

import (
	"context"

	"github.com/timandy/routine"

	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type txOp struct {
	//nolint:containedctx // Deferred post-commit cache mutation retains the caller's request context
	ctx context.Context
	fn  func(context.Context) Error
}

type txState struct {
	err       Error
	ops       []txOp
	active    bool
	committed bool
}

// CacheTransactionProvider implements Rays [TransactionProvider] to defer repository cache
// mutations/invalidations until the active transaction commits and discard them on rollback.
type CacheTransactionProvider struct {
	txManager TransactionManager
	local     routine.ThreadLocal[*txState]
	onError   func(context.Context, Error)
}

// NewCacheTransactionProvider creates a goroutine-local [CacheTransactionProvider].
func NewCacheTransactionProvider(txManager TransactionManager) *CacheTransactionProvider {
	return &CacheTransactionProvider{
		txManager: txManager,
		local:     routine.NewThreadLocal[*txState](),
	}
}

// SetErrorHandler registers a callback invoked when a deferred post-commit cache operation fails.
// Deferred cache failures are reported via this handler (and retained on [Error]) rather than
// returned from [Commit], so a cache error never fails an already-committed database transaction.
func (p *CacheTransactionProvider) SetErrorHandler(fn func(context.Context, Error)) {
	p.onError = fn
}

func (p *CacheTransactionProvider) Start() Error {
	p.local.Set(&txState{active: true})
	return nil
}

// Commit runs all deferred cache operations queued during the transaction.
// Cache errors are reported via the configured error handler and recorded on the provider
// without returning a commit failure to [TransactionManager], preserving the committed
// database transaction result.
//
// TODO(rays): Migrate deferred cache publication to TransactionManager.AfterCommit once
// AfterCommit is implemented in github.com/BeamFoundry/rays, so multi-provider transactions
// publish cache updates strictly after every backing database provider has committed.
func (p *CacheTransactionProvider) Commit() Error {
	st := p.local.Get()
	if st == nil || !st.active {
		return nil
	}
	ops := st.ops
	st.ops = nil
	st.committed = true
	st.active = false

	for _, op := range ops {
		if err := op.fn(op.ctx); err != nil {
			if st.err == nil {
				st.err = err
			}
			if p.onError != nil {
				p.onError(op.ctx, err)
			}
		}
	}
	return nil
}

func (p *CacheTransactionProvider) Rollback() Error {
	st := p.local.Get()
	if st != nil {
		st.ops = nil
		st.active = false
	}
	return nil
}

func (p *CacheTransactionProvider) End() {
	p.local.Remove()
}

func (p *CacheTransactionProvider) SetError(err Error) {
	st := p.local.Get()
	if st != nil {
		st.err = err
		st.ops = nil
		st.active = false
	}
}

func (p *CacheTransactionProvider) Error() Error {
	st := p.local.Get()
	if st == nil {
		return nil
	}
	return st.err
}

// ShouldBypassRead returns true when a Rays transaction is active on the current goroutine
// and txAware caching is enabled, ensuring reads observe DB transaction isolation.
func (p *CacheTransactionProvider) ShouldBypassRead(txAware bool) bool {
	return txAware && p != nil && p.txManager != nil && p.txManager.IsActive()
}

// DeferOrRun executes fn immediately when no transaction is active (or txAware is false).
// When a transaction is active, it enlists this provider into [TransactionManager] and queues fn
// to run only after the transaction commits.
//
//nolint:revive // flag-parameter: txAware mirrors repository Cacheable TxAware setting
func (p *CacheTransactionProvider) DeferOrRun(ctx context.Context, txAware bool, fn func(context.Context) Error) Error {
	if !txAware || p == nil || p.txManager == nil || !p.txManager.IsActive() {
		return fn(ctx)
	}
	st := p.local.Get()
	if st == nil || !st.active {
		if err := p.txManager.Enlist(p); err != nil {
			return err
		}
		st = p.local.Get()
	}
	st.ops = append(st.ops, txOp{ctx: ctx, fn: fn})
	return nil
}
