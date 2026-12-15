package api

import (
	"context"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/audit"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/cases"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/obs"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/pipeline"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/replay/gate"
	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/rules"
)

// Body limits.
const (
	MaxDecideBody = 1 << 20
	MaxBatchBody  = 5 << 20
	MaxRuleBody   = 1 << 20
)

// ReadinessTimeout bounds the readiness probe.
const ReadinessTimeout = 2 * time.Second

// Pinger is one readiness dependency.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Check names a readiness dependency.
type Check struct {
	Name   string
	Pinger Pinger
}

// Deps are the router dependencies.
type Deps struct {
	Logger   *slog.Logger
	Metrics  *obs.Metrics
	Pipeline *pipeline.Pipeline
	Rules    *rules.Manager
	Auth     *Auth
	Limiter  *RateLimiter
	Auditor  Auditor
	Audit    audit.Store
	// AuditHMACKey signs checkpoints. Without it the checkpoint endpoint is
	// unavailable rather than writing an unsigned checkpoint.
	AuditHMACKey       []byte
	AuditCheckpointDir string
	// DB backs replay jobs. It is optional so read-only deployments and unit
	// tests can omit it; replay endpoints then return 503.
	DB *pgxpool.Pool
	// Gate backs promotion-gate enforcement on rule activation.
	Gate              *gate.Guard
	BreakGlassEnabled bool
	Checks            []Check
	Version           string
	CORSOrigin        string
	// Phase 7 case management. Cases is nil on deployments without Postgres;
	// the case endpoints then return 503 rather than pretending to work.
	Cases *cases.Store
	// Users backs password login and the user admin API.
	Users *UserStore
	// TokenIssuer signs access tokens. Defaults to Auth.
	TokenIssuer     *Auth
	TokenAccessTTL  time.Duration
	TokenRefreshTTL time.Duration
	// PseudonymKey keys the analyst-visible identifier pseudonyms.
	PseudonymKey string
}

// Server holds the handler dependencies.
type Server struct {
	deps     Deps
	throttle *loginThrottle
}

// NewServer builds a Server.
func NewServer(d Deps) *Server {
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	if d.Auth == nil {
		d.Auth = NewAuth(AuthConfig{})
	}
	if d.Limiter == nil {
		d.Limiter = NewRateLimiter(nil)
	}
	if d.Auditor == nil {
		d.Auditor = NoopAuditor{Logger: d.Logger}
	}
	if d.Version == "" {
		d.Version = "dev"
	}
	if d.TokenIssuer == nil {
		d.TokenIssuer = d.Auth
	}
	return &Server{deps: d, throttle: newLoginThrottle(10, 5*time.Minute)}
}

// NewRouter assembles the chi router.
func NewRouter(d Deps) http.Handler {
	s := NewServer(d)
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(echoRequestID)
	r.Use(middleware.RealIP)
	r.Use(s.recoverer)
	r.Use(s.cors)
	r.Use(middleware.Compress(5, "application/json"))
	r.Use(obs.HTTPMiddleware(d.Metrics))
	r.Use(obs.RequestLogger(d.Logger))

	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)
	r.Get("/metrics", d.Metrics.Handler().ServeHTTP)
	r.Get("/version", s.version)

	// Credential exchange is unauthenticated by design; the dashboard BFF calls
	// these and keeps the tokens in httpOnly cookies.
	r.Post("/v1/auth/login", s.login)
	r.Post("/v1/auth/refresh", s.refresh)

	r.Group(func(r chi.Router) {
		r.Use(s.deps.Auth.Authenticate)
		r.Use(s.deps.Limiter.Middleware)

		// These depend on the principal, so they must live inside the
		// authenticated group.
		r.With(s.deps.Auth.Require("cases:read")).Post("/v1/auth/logout", s.logout)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/auth/me", s.me)
		r.With(s.deps.Auth.Require("cases:read")).Post("/v1/auth/mfa", s.enableMFA)

		r.With(s.deps.Auth.Require("decisions:write")).Post("/v1/decide", s.decide)
		r.With(s.deps.Auth.Require("decisions:write")).Post("/v1/decide/batch", s.decideBatch)
		r.With(s.deps.Auth.Require("decisions:read")).Get("/v1/decisions", s.listDecisions)
		r.With(s.deps.Auth.Require("decisions:read")).Get("/v1/decisions/{id}", s.getDecision)
		r.With(s.deps.Auth.Require("decisions:read")).Get("/v1/decisions/{id}/explain", s.Explain)
		r.With(s.deps.Auth.Require("decisions:read")).Get("/v1/metrics/rules", s.ruleMetrics)

		r.With(s.deps.Auth.Require("audit:read")).Get("/v1/audit", s.ListAudit)
		r.With(s.deps.Auth.Require("audit:read")).Get("/v1/audit/verify", s.VerifyAudit)
		r.With(s.deps.Auth.Require("audit:write")).Post("/v1/audit/checkpoint", s.CheckpointAudit)

		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay", s.listReplay)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay/{id}", s.getReplay)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay/{id}/report", s.replayReport)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay/{id}/report.md", s.replayReportMD)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay/{id}/deltas", s.replayDeltas)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay/{id}/rules", s.replayRules)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/replay/{id}/sweep", s.replaySweep)
		r.With(s.deps.Auth.Require("replay:read")).Get("/v1/datasets", s.listDatasets)
		r.With(s.deps.Auth.Require("replay:write")).Post("/v1/replay", s.createReplay)
		r.With(s.deps.Auth.Require("replay:write")).Post("/v1/replay/{id}/cancel", s.cancelReplay)
		r.With(s.deps.Auth.Require("replay:write")).Post("/v1/replay/{id}/gate", s.gateReplay)

		r.With(s.deps.Auth.Require("rules:write")).Post("/v1/rules/reload", s.reloadRules)
		r.With(s.deps.Auth.Require("rules:read")).Get("/v1/rules/active", s.activeRules)
		r.With(s.deps.Auth.Require("rules:read")).Get("/v1/rules/versions", s.ruleVersions)
		r.With(s.deps.Auth.Require("rules:write")).Put("/v1/rules/{id}", s.putRule)
		r.With(s.deps.Auth.Require("rules:write")).Post("/v1/rules/validate", s.validateRules)
		r.With(s.deps.Auth.Require("rules:write")).Post("/v1/rules/dry-run", s.dryRunRules)

		r.With(s.deps.Auth.Require("lists:read")).Get("/v1/lists", s.listLists)
		r.With(s.deps.Auth.Require("lists:write")).Post("/v1/lists", s.addList)
		r.With(s.deps.Auth.Require("lists:write")).Delete("/v1/lists/{id}", s.deleteList)

		// Phase 7 case queue and analyst workflow.
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/cases", s.listCases)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/events/stream", s.eventStream)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/cases/metrics", s.caseMetrics)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/cases/metrics/labels", s.caseLabelAgreement)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/cases/{id}", s.getCase)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/cases/{id}/graph", s.caseGraph)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/qa/summary", s.qaSummary)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/accounts/{id}/timeline", s.accountTimeline)
		r.With(s.deps.Auth.Require("cases:read")).Get("/v1/accounts/{id}/summary", s.accountSummary)
		r.With(s.deps.Auth.Require("cases:create")).Post("/v1/cases", s.createManualCase)
		r.With(s.deps.Auth.Require("cases:create")).Post("/v1/decisions/{id}/step-up-result", s.stepUpResult)
		r.With(s.deps.Auth.Require("cases:write")).Post("/v1/cases/next", s.claimNextCase)
		r.With(s.deps.Auth.Require("cases:write")).Post("/v1/cases/{id}/claim", s.claimCase)
		r.With(s.deps.Auth.Require("cases:write")).Post("/v1/cases/{id}/release", s.releaseCase)
		r.With(s.deps.Auth.Require("cases:write")).Post("/v1/cases/{id}/escalate", s.escalateCase)
		r.With(s.deps.Auth.Require("cases:note")).Post("/v1/cases/{id}/notes", s.addCaseNote)
		r.With(s.deps.Auth.Require("cases:resolve")).Post("/v1/cases/{id}/resolve", s.resolveCase)
		r.With(s.deps.Auth.Require("cases:assign")).Get("/v1/cases/assignees", s.listAssignees)
		r.With(s.deps.Auth.Require("cases:assign")).Post("/v1/cases/{id}/assign", s.assignCase)
		r.With(s.deps.Auth.Require("cases:approve")).Post("/v1/cases/{id}/approve", s.approveCase)
		r.With(s.deps.Auth.Require("cases:approve")).Post("/v1/cases/{id}/reject-approval", s.rejectApprovalCase)
		r.With(s.deps.Auth.Require("cases:reopen")).Post("/v1/cases/{id}/reopen", s.reopenCase)
		r.With(s.deps.Auth.Require("cases:resolve")).Post("/v1/cases/{id}/second-review", s.secondReview)

		// Analyst administration.
		r.With(s.deps.Auth.Require("users:read")).Get("/v1/users", s.listUsers)
		r.With(s.deps.Auth.Require("users:write")).Post("/v1/users", s.createUser)
		r.With(s.deps.Auth.Require("users:write")).Put("/v1/users/{id}/role", s.setUserRole)
		r.With(s.deps.Auth.Require("users:write")).Put("/v1/users/{id}/password", s.setUserPassword)
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		// Preflight reaches the catch-all because it names no concrete route.
		if r.Method == http.MethodOptions {
			s.cors(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})).ServeHTTP(w, r)
			return
		}
		writeProblem(w, r, http.StatusNotFound, "NOT_FOUND", "Not found", "no route for "+r.Method+" "+r.URL.Path)
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeProblem(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Method not allowed",
			r.Method+" is not supported for this route")
	})
	return r
}

func echoRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id := middleware.GetReqID(r.Context()); id != "" {
			w.Header().Set("X-Request-ID", id)
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.deps.Logger.Error("http panic", "panic", rec,
					"request_id", middleware.GetReqID(r.Context()), "stack", string(debug.Stack()))
				writeProblem(w, r, http.StatusInternalServerError, "INTERNAL", "Internal error",
					"the request could not be completed")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) cors(next http.Handler) http.Handler {
	origin := strings.TrimSpace(s.deps.CORSOrigin)
	if origin == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Origin"), origin) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, X-Fail-Policy, X-Request-ID")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Max-Age", "300")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statusBody struct {
	Status string `json:"status"`
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, statusBody{Status: "ok"})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), ReadinessTimeout)
	defer cancel()
	state := "ok"
	code := http.StatusOK
	failed := ""
	if s.deps.Rules == nil || s.deps.Rules.Degraded() {
		state, code, failed = "degraded", http.StatusServiceUnavailable, "rules"
	}
	for _, c := range s.deps.Checks {
		if err := c.Pinger.Ping(ctx); err != nil {
			s.deps.Logger.Error("readiness check failed", "check", c.Name, "error", err)
			state, code, failed = "unavailable", http.StatusServiceUnavailable, c.Name
			break
		}
	}
	version := ""
	if s.deps.Rules != nil {
		version = s.deps.Rules.Source()
	}
	writeJSON(w, code, map[string]string{"status": state, "failed": failed, "rules": version, "version": s.deps.Version})
}

func (s *Server) version(w http.ResponseWriter, _ *http.Request) {
	ruleVersion := 0
	if s.deps.Rules != nil {
		ruleVersion = s.deps.Rules.Current().Version
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "decision-api", "version": s.deps.Version,
		"api": "v1", "rule_set_version": ruleVersion,
	})
}
