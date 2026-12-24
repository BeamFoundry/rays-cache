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
}

// NewCacheTransactionProvider creates a goroutine-local [CacheTransactionProvider].
func NewCacheTransactionProvider(txManager TransactionManager) *CacheTransactionProvider {
	return &CacheTransactionProvider{
		txManager: txManager,
		local:     routine.NewThreadLocal[*txState](),
	}
}

func (p *CacheTransactionProvider) Start() Error {
	p.local.Set(&txState{active: true})
	return nil
}

func (p *CacheTransactionProvider) Commit() Error {
	st := p.local.Get()
	if st == nil || !st.active {
		return nil
	}
	ops := st.ops
	st.ops = nil
	st.committed = true
	st.active = false

	var firstErr Error
	for _, op := range ops {
		if err := op.fn(op.ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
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
