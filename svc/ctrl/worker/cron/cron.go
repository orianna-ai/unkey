// Package cron implements the unified Restate CronService.
//
// All scheduled background tasks are handlers on a single
// hydra.v1.CronService virtual object. Each handler:
//
//   - Owns its own VO key semantics (period suffix, "default", or
//     ignored — see the per-task files for details).
//   - Pings its own healthcheck.Heartbeat after success.
//   - Can be tuned individually with restate.ConfigureHandler at Bind
//     time (see worker/run.go).
//
// Per-task implementations live in sibling files (quota_check.go,
// key_refill.go, etc.) so the package stays flat and a new task is
// "add a proto method, add a Go file" rather than "spin up a new
// package".
package cron

import (
	hydrav1 "github.com/unkeyed/unkey/gen/proto/hydra/v1"
	rldb "github.com/unkeyed/unkey/internal/services/ratelimit/db"
	"github.com/unkeyed/unkey/pkg/assert"
	"github.com/unkeyed/unkey/pkg/clickhouse"
	"github.com/unkeyed/unkey/pkg/clock"
	"github.com/unkeyed/unkey/pkg/db"
	"github.com/unkeyed/unkey/pkg/healthcheck"
)

// Service implements [hydrav1.CronServiceServer]. One struct holds every
// dependency any task needs; per-task wiring is done by reading the
// relevant fields inside each handler.
type Service struct {
	hydrav1.UnimplementedCronServiceServer

	db         db.Database
	clickhouse clickhouse.ClickHouse
	clock      clock.Clock
	rldb       *rldb.Database

	slackQuotaCheckWebhookURL string

	heartbeats Heartbeats
}

var _ hydrav1.CronServiceServer = (*Service)(nil)

// Heartbeats groups the per-task healthcheck pingers. Every field must
// be non-nil — use healthcheck.NewNoop() for tasks where monitoring is
// not configured. This keeps each handler's heartbeat call unconditional
// (no nil checks scattered through the codebase).
type Heartbeats struct {
	QuotaCheck      healthcheck.Heartbeat
	KeyRefill       healthcheck.Heartbeat
	KeyLastUsedSync healthcheck.Heartbeat
	AuditLogExport  healthcheck.Heartbeat
}

// Config holds Service dependencies. All fields except SlackQuotaCheckWebhookURL
// are required.
type Config struct {
	// DB is the primary application database. Must not be nil.
	DB db.Database
	// Clickhouse is the analytics database. Must not be nil — pass
	// clickhouse.NewNoop() if unavailable.
	Clickhouse clickhouse.ClickHouse
	// Clock provides timestamps for cutoffs. Optional; defaults to a real clock.
	Clock clock.Clock
	// RatelimitDB wraps the ratelimit_blocklist database. Must not be nil.
	RatelimitDB *rldb.Database

	// SlackQuotaCheckWebhookURL is the Slack webhook for quota-exceeded
	// notifications. Empty disables Slack notifications.
	SlackQuotaCheckWebhookURL string

	// Heartbeats is the per-task healthcheck wiring. Every field is required.
	Heartbeats Heartbeats
}

// New constructs a Service. Returns an error if any required field is
// missing.
func New(cfg Config) (*Service, error) {
	if err := assert.All(
		assert.NotNil(cfg.DB, "DB must not be nil"),
		assert.NotNil(cfg.Clickhouse, "Clickhouse must not be nil; use clickhouse.NewNoop() if unavailable"),
		assert.NotNil(cfg.RatelimitDB, "RatelimitDB must not be nil"),
		assert.NotNil(cfg.Heartbeats.QuotaCheck, "Heartbeats.QuotaCheck must not be nil; use healthcheck.NewNoop()"),
		assert.NotNil(cfg.Heartbeats.KeyRefill, "Heartbeats.KeyRefill must not be nil; use healthcheck.NewNoop()"),
		assert.NotNil(cfg.Heartbeats.KeyLastUsedSync, "Heartbeats.KeyLastUsedSync must not be nil; use healthcheck.NewNoop()"),
		assert.NotNil(cfg.Heartbeats.AuditLogExport, "Heartbeats.AuditLogExport must not be nil; use healthcheck.NewNoop()"),
	); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.New()
	}
	return &Service{
		UnimplementedCronServiceServer: hydrav1.UnimplementedCronServiceServer{},
		db:                             cfg.DB,
		clickhouse:                     cfg.Clickhouse,
		clock:                          cfg.Clock,
		rldb:                           cfg.RatelimitDB,
		slackQuotaCheckWebhookURL:      cfg.SlackQuotaCheckWebhookURL,
		heartbeats:                     cfg.Heartbeats,
	}, nil
}
