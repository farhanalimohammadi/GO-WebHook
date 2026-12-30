package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres/gen"
)

type txCtxKey struct{}

// TxManager implements ports.TxManager using pgxpool transactions stored transparently in context.
type TxManager struct {
	pool *pgxpool.Pool
}

func NewTxManager(pool *pgxpool.Pool) *TxManager {
	return &TxManager{pool: pool}
}

// WithinTx runs fn inside a PostgreSQL transaction, rolling back on error or panic and committing on nil.
func (m *TxManager) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	// Support nested WithinTx calls cleanly by reusing the active transaction if already present.
	if _, ok := txFromContext(ctx); ok {
		return fn(ctx)
	}

	tx, err := m.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin postgres tx: %w", err)
	}

	txCtx := context.WithValue(ctx, txCtxKey{}, tx)
	committed := false
	defer func() {
		if !committed {
			if rbErr := tx.Rollback(context.Background()); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
				_ = rbErr
			}
		}
	}()

	if err = fn(txCtx); err != nil {
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit postgres tx: %w", err)
	}
	committed = true
	return nil
}

func txFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txCtxKey{}).(pgx.Tx)
	return tx, ok
}

func querierFor(ctx context.Context, pool *pgxpool.Pool) *gen.Queries {
	if tx, ok := txFromContext(ctx); ok {
		return gen.New(tx)
	}
	return gen.New(pool)
}
