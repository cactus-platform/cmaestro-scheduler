// Package storetest gives tests a real database.
package storetest

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/cactus-platform/cmaestro-scheduler/internal/config"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
)

// Open opens an empty database. It needs a Postgres on this machine, whose port is
// in CACTUS_TEST_POSTGRES, with "test" as its user, password and database. Everything
// in its schema "scheduler" is deleted.
func Open(t *testing.T, now func() time.Time) *store.Store {
	t.Helper()
	port, _ := strconv.Atoi(os.Getenv("CACTUS_TEST_POSTGRES"))
	if port == 0 {
		t.Skip("CACTUS_TEST_POSTGRES is not set")
	}
	ctx := context.Background()
	s, err := store.Open(ctx, config.SQL{Host: "127.0.0.1", Port: port, User: "test", Password: "test", Database: "test"}, 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Pool.Close)
	if _, err := s.Pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+store.Schema+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	s.Now = now
	return s
}
