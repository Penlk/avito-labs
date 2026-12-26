//go:build integration

package outbox_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
)

func database(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required: run make test-integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{"test_" + strings.ReplaceAll(uuid.NewString(), "-", "")}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cleanupCancel()
		defer admin.Close()
		if _, err := admin.Exec(cleanupCtx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	files, err := filepath.Glob("../../../migrations/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("migration files: %v", err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		_, up, ok := strings.Cut(string(data), "-- +goose Up")
		if !ok {
			t.Fatalf("missing Up in %s", file)
		}
		up, _, _ = strings.Cut(up, "-- +goose Down")
		if _, err := pool.Exec(ctx, up); err != nil {
			t.Fatalf("migrate %s: %v", file, err)
		}
	}
	return pool
}

func newTrip(t *testing.T, driver uuid.UUID) domain.Trip {
	t.Helper()
	point, err := vo.NewCoordinates(55, 37)
	if err != nil {
		t.Fatal(err)
	}
	price, err := vo.NewPrice(1000)
	if err != nil {
		t.Fatal(err)
	}
	entity, err := domain.NewTrip(driver, uuid.New(), point, price, point)
	if err != nil {
		t.Fatal(err)
	}
	return *entity
}

func TestOutboxMigrationDownAndUp(t *testing.T) {
	pool := database(t)
	data, err := os.ReadFile("../../../migrations/00007_add_outbox_events.sql")
	if err != nil {
		t.Fatal(err)
	}
	_, up, _ := strings.Cut(string(data), "-- +goose Up")
	up, down, _ := strings.Cut(up, "-- +goose Down")
	if _, err := pool.Exec(t.Context(), down); err != nil {
		t.Fatal(err)
	}
	var missing bool
	if err := pool.QueryRow(t.Context(), `SELECT to_regclass('outbox_events') IS NULL`).Scan(&missing); err != nil || !missing {
		t.Fatalf("down failed: %t %v", missing, err)
	}
	if _, err := pool.Exec(t.Context(), up); err != nil {
		t.Fatal(err)
	}
	var indexes int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_indexes WHERE schemaname=current_schema() AND tablename='outbox_events'`).Scan(&indexes); err != nil || indexes != 3 {
		t.Fatalf("up indexes=%d err=%v", indexes, err)
	}
}
