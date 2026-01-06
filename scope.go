package scope

import (
	"context"
	"database/sql"
	"testing"
)

type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type TxTestDB struct {
	tx *sql.Tx
}

// New は新しいテスト用トランザクションを開始し、テスト終了時に自動ロールバックする
func New(t *testing.T, db *sql.DB) *TxTestDB {
	t.Helper()

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("dbtest: failed to begin transaction: %v", err)
	}

	t.Cleanup(func() {
		_ = tx.Rollback()
	})

	return &TxTestDB{tx: tx}
}

// Tx は内部のトランザクションを返す
func (d *TxTestDB) Tx() *sql.Tx {
	return d.tx
}

// InsertFixture はテストデータを挿入するヘルパー
func (d *TxTestDB) InsertFixture(t *testing.T, ctx context.Context, query string, args ...any) {
	t.Helper()

	_, err := d.tx.ExecContext(ctx, query, args...)
	if err != nil {
		t.Fatalf("dbtest: InsertFixture failed: %v", err)
	}
}
