package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/go-connections/nat"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/config"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/events"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/features"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/obs"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/pipeline"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/rules"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/store"
)

func workerConfig(t *testing.T) *config.Config {
	t.Helper()
	feats, err := config.LoadFeatures(filepath.Join("..", "..", "config", "features.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return &config.Config{
		KafkaBrokers: []string{"127.0.0.1:1"}, PostgresHost: "127.0.0.1", PostgresPort: 1,
		PostgresUser: "fade", PostgresPassword: "fade", PostgresDB: "fade", Features: feats,
	}
}

func startContainer(t *testing.T, req testcontainers.ContainerRequest) (string, int) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req, Started: true,
	})
	if err != nil {
		t.Skipf("start %s: %v", req.Image, err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(c) })
	host, err := c.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := c.MappedPort(ctx, nat.Port(req.ExposedPorts[0]))
	if err != nil {
		t.Fatal(err)
	}
	return host, port.Int()
}

func TestAsyncDecisionsRefuseToStartWithoutLists(t *testing.T) {
	t.Setenv("RULES_DIR", filepath.Join("..", "..", "rules"))
	t.Setenv("SPOOL_DIR", t.TempDir())
	if _, _, err := buildDecider(context.Background(), workerConfig(t), slog.Default(),
		obs.NewMetrics("worker-no-lists"), nil, nil); err == nil {
		t.Fatal("started without the block list")
	}
}

func TestAsyncDecisionsUseListsAndScorer(t *testing.T) {
	ctx := context.Background()
	cfg := workerConfig(t)
	cfg.PostgresHost, cfg.PostgresPort = startContainer(t, testcontainers.ContainerRequest{
		Image: "postgres:16.6-alpine3.20", ExposedPorts: []string{"5432/tcp"},
		Env:        map[string]string{"POSTGRES_USER": "fade", "POSTGRES_PASSWORD": "fade", "POSTGRES_DB": "fade"},
		WaitingFor: wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
	})
	redisHost, redisPort := startContainer(t, testcontainers.ContainerRequest{
		Image: "redis:7.4.1-alpine3.20", ExposedPorts: []string{"6379/tcp"},
		WaitingFor: wait.ForListeningPort("6379/tcp"),
	})
	pool, err := store.NewPostgresPool(ctx, cfg.PostgresDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	migrations, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.up.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("migrations: %v", err)
	}
	sort.Strings(migrations)
	for _, path := range migrations {
		sql, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	if _, err := pipeline.NewPostgresStore(pool).AddList(ctx, pipeline.ListEntry{
		ListType: pipeline.ListBlock, Subject: pipeline.SubjectAccount, Value: "acct_blocked",
		Reason: "test", CreatedBy: "test",
	}); err != nil {
		t.Fatal(err)
	}

	var scored atomic.Int64
	scorer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		scored.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer scorer.Close()
	t.Setenv("ML_SCORER_URL", scorer.URL)
	t.Setenv("RULES_DIR", filepath.Join("..", "..", "rules"))
	t.Setenv("SPOOL_DIR", t.TempDir())

	rdb := redis.NewClient(&redis.Options{Addr: net.JoinHostPort(redisHost, strconv.Itoa(redisPort))})
	defer func() { _ = rdb.Close() }()
	features := features.NewStore(rdb, cfg.Features, time.Minute, 24*time.Hour, features.Hooks{})
	decider, closeDecider, err := buildDecider(ctx, cfg, slog.Default(), obs.NewMetrics("worker-lists"), features, rdb)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDecider()

	event := func(id, account string) *events.Event {
		return &events.Event{
			EventID: id, EventTimeMS: time.Now().UnixMilli(), TxnType: events.P2PSend, Amount: 1000,
			Currency: "RWF", Channel: events.ChannelApp,
			Sender:    events.Sender{AccountID: account, DeviceID: "dev_1", AccountAgeDays: 100, KYCTier: 2, BalanceBefore: 9000},
			Recipient: events.Recipient{AccountID: "acct_000002"},
		}
	}
	// A generous deadline keeps container latency from degrading the decision.
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	blocked, err := decider.Decide(dctx, event("01JA1Z6Q2M8N4P7R9T2V5X8B3C", "acct_blocked"), pipeline.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if blocked.Decision != rules.Block {
		t.Fatalf("blocked account got %s", blocked.Decision)
	}
	if scored.Load() == 0 {
		t.Fatal("the scorer was never called")
	}
}
