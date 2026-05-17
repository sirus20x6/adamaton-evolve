package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

// QualityObservationInput records the outcome of a training run that
// consumed DatasetVersionID. EvalDelta + Won are both optional (use
// pointers so "unset" round-trips cleanly through Temporal JSON
// marshalling); supply whichever your trainer can compute.
//
// DistillRunID points at evo.distill_runs.id but is not FK-enforced
// in the schema — this column is deliberately decoupled from the evo
// schema so quality_observations can be ranked / dropped / migrated
// without touching the evolutionary loop.
type QualityObservationInput struct {
	DatasetVersionID uuid.UUID
	DistillRunID     uuid.UUID
	EvalDelta        *float32
	Won              *bool
	RawMetrics       map[string]any
}

// QualityObservationOutput identifies the inserted row.
type QualityObservationOutput struct {
	ObservationID uuid.UUID
}

// RecordQualityObservation appends a single row to
// evo_datasets.quality_observations. No workflow wrapper is needed —
// this is a one-shot insert with no orchestration around it.
//
// Idempotency: NOT idempotent. The same training run calling twice
// will produce two rows. The trainer is expected to call this exactly
// once per (dataset_version, distill_run) pair, but we don't enforce a
// uniqueness constraint because the same dataset_version can legitimately
// be evaluated multiple times by the same distill run (e.g. retried
// after a flaky eval).
func (a *Activities) RecordQualityObservation(
	ctx context.Context, in QualityObservationInput,
) (*QualityObservationOutput, error) {
	if in.DatasetVersionID == uuid.Nil {
		return nil, errors.New("RecordQualityObservation: DatasetVersionID is required")
	}
	if in.DistillRunID == uuid.Nil {
		return nil, errors.New("RecordQualityObservation: DistillRunID is required")
	}

	rawJSON, err := json.Marshal(in.RawMetrics)
	if err != nil {
		return nil, fmt.Errorf("RecordQualityObservation: marshal raw_metrics: %w", err)
	}
	if len(rawJSON) == 0 || string(rawJSON) == "null" {
		rawJSON = []byte("{}")
	}

	var obsID uuid.UUID
	if err := a.Store.Pool.QueryRow(ctx, `
        INSERT INTO evo_datasets.quality_observations
            (version_id, distill_run_id, eval_delta, won, raw_metrics)
        VALUES ($1, $2, $3, $4, $5::jsonb)
        RETURNING id
    `, in.DatasetVersionID, in.DistillRunID, in.EvalDelta, in.Won, string(rawJSON)).Scan(&obsID); err != nil {
		return nil, fmt.Errorf("RecordQualityObservation: %w", err)
	}

	a.Logger.WithFields(logrus.Fields{
		"observation_id":   obsID,
		"version_id":       in.DatasetVersionID,
		"distill_run_id":   in.DistillRunID,
		"eval_delta_known": in.EvalDelta != nil,
	}).Info("quality observation recorded")
	return &QualityObservationOutput{ObservationID: obsID}, nil
}
