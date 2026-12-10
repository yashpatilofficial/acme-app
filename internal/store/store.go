// Package store owns each service's PostgreSQL schema: embedded goose migrations run at startup,
// so a fresh database (e.g. after a DR rebuild) is usable without manual steps.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/database"
)

//go:embed migrations
var migrations embed.FS

var ErrNotFound = errors.New("not found")

type Item struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Quantity  int       `json:"quantity"`
	CreatedAt time.Time `json:"created_at"`
}

type Store struct {
	Pool *pgxpool.Pool
}

// Open connects and applies the migration set for the given service ("api" or "worker").
func Open(ctx context.Context, url, migrationSet string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MaxConns = 10
	cfg.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if err := migrate(ctx, pool, migrationSet); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

func migrate(ctx context.Context, pool *pgxpool.Pool, set string) error {
	sub, err := fs.Sub(migrations, "migrations/"+set)
	if err != nil {
		return fmt.Errorf("migration set %q: %w", set, err)
	}
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }() // closes the sql.DB wrapper only; the pool stays open

	// A version table per migration set keeps services independent even if they share a database.
	versions, err := database.NewStore(goose.DialectPostgres, "goose_version_"+set)
	if err != nil {
		return fmt.Errorf("goose store: %w", err)
	}
	provider, err := goose.NewProvider("", db, sub, goose.WithStore(versions))
	if err != nil {
		return fmt.Errorf("goose: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrate %s: %w", set, err)
	}
	return nil
}

func (s *Store) Close() { s.Pool.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.Pool.Ping(ctx) }

func (s *Store) CreateItem(ctx context.Context, name string, quantity int) (Item, error) {
	var it Item
	err := s.Pool.QueryRow(ctx,
		`INSERT INTO items (name, quantity) VALUES ($1, $2) RETURNING id, name, quantity, created_at`,
		name, quantity).Scan(&it.ID, &it.Name, &it.Quantity, &it.CreatedAt)
	return it, err
}

func (s *Store) GetItem(ctx context.Context, id int64) (Item, error) {
	var it Item
	err := s.Pool.QueryRow(ctx,
		`SELECT id, name, quantity, created_at FROM items WHERE id = $1`, id).
		Scan(&it.ID, &it.Name, &it.Quantity, &it.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return it, ErrNotFound
	}
	return it, err
}

func (s *Store) ListItems(ctx context.Context, limit int) ([]Item, error) {
	rows, err := s.Pool.Query(ctx,
		`SELECT id, name, quantity, created_at FROM items ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Item])
}

// RecordAudit stores one processed event. Redelivered events are ignored, so processing is idempotent.
func (s *Store) RecordAudit(ctx context.Context, it Item, producer string) (inserted bool, err error) {
	tag, err := s.Pool.Exec(ctx,
		`INSERT INTO item_audit (item_id, name, quantity, created_at, producer)
		 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (item_id) DO NOTHING`,
		it.ID, it.Name, it.Quantity, it.CreatedAt, producer)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Store) CountAudit(ctx context.Context) (int64, error) {
	var n int64
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM item_audit`).Scan(&n)
	return n, err
}
