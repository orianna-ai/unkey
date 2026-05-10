package cron

import (
	"fmt"
	"strconv"

	restate "github.com/restatedev/sdk-go"
	hydrav1 "github.com/unkeyed/unkey/gen/proto/hydra/v1"
	"github.com/unkeyed/unkey/pkg/logger"
)

// keyLastUsedSyncPartitions is the number of concurrent hash-partition
// workers fanned out by the orchestrator.
const keyLastUsedSyncPartitions = 8

// RunKeyLastUsedSync orchestrates per-partition syncs of last_used_at
// from ClickHouse to MySQL by fanning out to KeyLastUsedPartitionService.
// The partition service is its own VO with persisted cursor state per
// partition; this handler only coordinates.
//
// Stateless — VO key is ignored. Each partition invocation is independent
// and can run in parallel; this handler waits for all results before
// pinging the heartbeat.
func (s *Service) RunKeyLastUsedSync(
	ctx restate.ObjectContext,
	_ *hydrav1.RunKeyLastUsedSyncRequest,
) (*hydrav1.RunKeyLastUsedSyncResponse, error) {
	logger.Info("running key last used sync", "partitions", keyLastUsedSyncPartitions)

	type partitionFuture = restate.ResponseFuture[*hydrav1.SyncPartitionResponse]
	futures := make([]partitionFuture, keyLastUsedSyncPartitions)
	for i := range keyLastUsedSyncPartitions {
		client := hydrav1.NewKeyLastUsedPartitionServiceClient(ctx, strconv.Itoa(i))
		futures[i] = client.SyncPartition().RequestFuture(&hydrav1.SyncPartitionRequest{
			TotalPartitions: int32(keyLastUsedSyncPartitions),
		})
	}

	var totalSynced int32
	for i, fut := range futures {
		resp, err := fut.Response()
		if err != nil {
			return nil, fmt.Errorf("partition %d error: %w", i, err)
		}
		totalSynced += resp.GetKeysSynced()
	}

	logger.Info("key last used sync complete", "keys_synced", totalSynced)

	if _, err := restate.Run(ctx, func(rc restate.RunContext) (restate.Void, error) {
		return restate.Void{}, s.heartbeats.KeyLastUsedSync.Ping(rc)
	}, restate.WithName("send heartbeat")); err != nil {
		return nil, fmt.Errorf("send heartbeat: %w", err)
	}

	return &hydrav1.RunKeyLastUsedSyncResponse{
		KeysSynced: totalSynced,
	}, nil
}
