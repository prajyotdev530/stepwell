// Package testdb gives each test its own database in one shared PostgreSQL container.
package testdb

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/prajyotdev530/stepwell/internal/store"
)

const Image = "postgres:17-alpine"

var next atomic.Int64

// server starts PostgreSQL once per test binary; testcontainers removes it afterwards.
var server = sync.OnceValues(func() (string, error) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        Image,
			Env:          map[string]string{"POSTGRES_PASSWORD": "test"},
			ExposedPorts: []string{"5432/tcp"},
			WaitingFor:   wait.ForLog("ready to accept connections").WithOccurrence(2).WithStartupTimeout(time.Minute),
		},
	})
	if err != nil {
		return "", err
	}
	host, err := c.Endpoint(ctx, "")
	if err != nil {
		return "", err
	}
	return "postgres://postgres:test@" + host + "/%s?sslmode=disable", nil
})

func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base, err := server()
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, fmt.Sprintf(base, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("test_%d", next.Add(1))
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, fmt.Sprintf(base, name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pool
}
