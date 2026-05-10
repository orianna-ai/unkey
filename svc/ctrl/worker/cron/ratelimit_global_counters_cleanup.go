package cron

import (
	"fmt"

	restate "github.com/restatedev/sdk-go"
	hydrav1 "github.com/unkeyed/unkey/gen/proto/hydra/v1"
	"github.com/unkeyed/unkey/pkg/logger"
)

// RunRatelimitGlobalCountersCleanup deletes every ratelimit_global_counters
// row whose expires_at is in the past relative to s.clock. The DELETE is
// wrapped in restate.Run so a crash or retry replays cleanly: at-least-
// once delivery on a deterministic DELETE is safe.
//
// Stateless — the VO key is ignored. Local in-memory state in the
// ratelimit service is cleaned by its own janitor, and the hot path
// filters on expires_at, so the lag between this cron firing and rows
// actually disappearing is only a storage concern, not a correctness one.
func (s *Service) RunRatelimitGlobalCountersCleanup(
	ctx restate.ObjectContext,
	_ *hydrav1.RunRatelimitGlobalCountersCleanupRequest,
) (*hydrav1.RunRatelimitGlobalCountersCleanupResponse, error) {
	cutoff := s.clock.Now().UnixMilli()

	deleted, err := restate.Run(ctx, func(rc restate.RunContext) (int64, error) {
		return s.rldb.RW().GlobalCountersDeleteExpired(rc, uint64(cutoff))
	}, restate.WithName("delete expired"))
	if err != nil {
		return nil, fmt.Errorf("delete expired global counter rows: %w", err)
	}

	logger.Info("ratelimit global counters cleanup complete",
		"rows_deleted", deleted,
		"cutoff_ms", cutoff,
	)

	return &hydrav1.RunRatelimitGlobalCountersCleanupResponse{
		RowsDeleted: deleted,
	}, nil
}
