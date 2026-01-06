package scope_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/HMasataka/scope"
	_ "github.com/mattn/go-sqlite3"
)

// User はユーザーエンティティ
type User struct {
	ID    int64
	Name  string
	Email string
}

// UserRepository はユーザーリポジトリ
type UserRepository struct {
	querier scope.Querier
}

// NewUserRepository は新しいUserRepositoryを作成
func NewUserRepository(q scope.Querier) *UserRepository {
	return &UserRepository{querier: q}
}

// Create はユーザーを作成
func (r *UserRepository) Create(ctx context.Context, name, email string) (*User, error) {
	result, err := r.querier.ExecContext(ctx,
		"INSERT INTO users (name, email) VALUES (?, ?)",
		name, email,
	)
	if err != nil {
		return nil, err
	}

	id, err := result.LastInsertId()
	if err != nil {
		return nil, err
	}

	return &User{ID: id, Name: name, Email: email}, nil
}

// FindByEmail はメールアドレスでユーザーを検索
func (r *UserRepository) FindByEmail(ctx context.Context, email string) (*User, error) {
	row := r.querier.QueryRowContext(ctx,
		"SELECT id, name, email FROM users WHERE email = ?",
		email,
	)

	var u User
	if err := row.Scan(&u.ID, &u.Name, &u.Email); err != nil {
		return nil, err
	}

	return &u, nil
}

// FindAll は全ユーザーを取得
func (r *UserRepository) FindAll(ctx context.Context) ([]*User, error) {
	rows, err := r.querier.QueryContext(ctx, "SELECT id, name, email FROM users")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []*User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Name, &u.Email); err != nil {
			return nil, err
		}
		users = append(users, &u)
	}

	return users, nil
}

// setupDB はテスト用DBを準備
func setupDB(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE users (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			email TEXT UNIQUE NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	t.Cleanup(func() {
		_ = db.Close()
	})

	return db
}

// === テストコード ===

func TestUserRepository_Create(t *testing.T) {
	db := setupDB(t)
	testDB := scope.New(t, db)
	ctx := context.Background()

	// リポジトリにトランザクションを注入
	repo := NewUserRepository(testDB.Tx())

	// ユーザー作成
	user, err := repo.Create(ctx, "山田太郎", "yamada@example.com")
	if err != nil {
		t.Fatalf("failed to create user: %v", err)
	}

	// 検証
	if user.ID == 0 {
		t.Error("expected user ID to be set")
	}
	if user.Name != "山田太郎" {
		t.Errorf("unexpected name: got %q", user.Name)
	}
	if user.Email != "yamada@example.com" {
		t.Errorf("unexpected email: got %q", user.Email)
	}

	// テスト終了後、データは自動でロールバックされる
}

func TestUserRepository_FindByEmail(t *testing.T) {
	db := setupDB(t)
	testDB := scope.New(t, db)
	ctx := context.Background()

	// フィクスチャデータを挿入
	testDB.InsertFixture(t, ctx,
		"INSERT INTO users (name, email) VALUES (?, ?)",
		"佐藤花子", "sato@example.com",
	)

	repo := NewUserRepository(testDB.Tx())

	// 検索
	user, err := repo.FindByEmail(ctx, "sato@example.com")
	if err != nil {
		t.Fatalf("failed to find user: %v", err)
	}

	if user.Name != "佐藤花子" {
		t.Errorf("unexpected name: got %q, want %q", user.Name, "佐藤花子")
	}
}

func TestUserRepository_FindByEmail_NotFound(t *testing.T) {
	db := setupDB(t)
	testDB := scope.New(t, db)
	ctx := context.Background()

	repo := NewUserRepository(testDB.Tx())

	// 存在しないユーザーを検索
	_, err := repo.FindByEmail(ctx, "notfound@example.com")
	if err != sql.ErrNoRows {
		t.Errorf("expected ErrNoRows, got %v", err)
	}
}

func TestUserRepository_FindAll(t *testing.T) {
	db := setupDB(t)
	testDB := scope.New(t, db)
	ctx := context.Background()

	// 複数のフィクスチャデータを挿入
	testDB.InsertFixture(t, ctx, "INSERT INTO users (name, email) VALUES (?, ?)", "User1", "user1@example.com")
	testDB.InsertFixture(t, ctx, "INSERT INTO users (name, email) VALUES (?, ?)", "User2", "user2@example.com")
	testDB.InsertFixture(t, ctx, "INSERT INTO users (name, email) VALUES (?, ?)", "User3", "user3@example.com")

	repo := NewUserRepository(testDB.Tx())

	users, err := repo.FindAll(ctx)
	if err != nil {
		t.Fatalf("failed to find all users: %v", err)
	}

	if len(users) != 3 {
		t.Errorf("expected 3 users, got %d", len(users))
	}
}

// サブテストでのデータ分離を確認
func TestUserRepository_DataIsolation(t *testing.T) {
	db := setupDB(t)

	t.Run("create_users", func(t *testing.T) {
		testDB := scope.New(t, db)
		ctx := context.Background()
		repo := NewUserRepository(testDB.Tx())

		_, err := repo.Create(ctx, "Test User", "test@example.com")
		if err != nil {
			t.Fatalf("failed to create: %v", err)
		}

		users, _ := repo.FindAll(ctx)
		if len(users) != 1 {
			t.Errorf("expected 1 user, got %d", len(users))
		}
	})

	t.Run("verify_rollback", func(t *testing.T) {
		testDB := scope.New(t, db)
		ctx := context.Background()
		repo := NewUserRepository(testDB.Tx())

		// 前のサブテストのデータはロールバックされている
		users, _ := repo.FindAll(ctx)
		if len(users) != 0 {
			t.Errorf("expected 0 users after rollback, got %d", len(users))
		}
	})
}
