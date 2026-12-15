package api

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/auth"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/cases"
)

// Run with FADE_BROWSER_TEST=1 go test ./internal/api -run TestDashboardBrowser -count=1 -v.
// Requires Docker, Node 22+, npm ci in dashboard, and Chromium on PATH.
func TestDashboardBrowser(t *testing.T) {
	if os.Getenv("FADE_BROWSER_TEST") != "1" {
		t.Skip("opt-in dashboard browser test")
	}
	t.Setenv("FADE_TEST_POSTGRES_DSN", "")
	env := newCaseTestEnv(t)
	env.seedUsers(t)
	if _, err := NewUserStore(env.pool).CreateUser(context.Background(), "analyst2", "Second analyst", auth.RoleAnalyst, "analyst-password-123"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if _, err := NewUserStore(env.pool).CreateUser(ctx, "auditor1", "auditor1", auth.RoleAuditor, "auditor-password-123"); err != nil {
		t.Fatal(err)
	}
	c, err := env.store.Create(ctx, cases.CreateInput{Source: cases.SourceDecision, DecisionClass: "BLOCK", PrimaryDecision: "browser-test", AccountID: "browser-test", RiskScore: 80, AmountTotal: 6000000, Actor: "case-worker", ActorRole: "service", Now: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(env.handler)
	defer server.Close()
	cmd := exec.CommandContext(ctx, "node", "tests/approval.mjs", strconv.FormatInt(c.ID, 10))
	cmd.Dir = "../../dashboard"
	cmd.Env = append(os.Environ(), "API_BASE_URL="+server.URL, "NEXT_TELEMETRY_DISABLED=1")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
