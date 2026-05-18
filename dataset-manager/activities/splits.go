package activities

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/splits"
)

// MakeSplitsInput drives a single ratio-based split-set creation
// (train/val/test or any other named partition). For k-fold, see
// MakeKFoldSplits.
type MakeSplitsInput struct {
	VersionID  uuid.UUID
	Name       string
	Salt       string
	Ratios     []float32
	SplitNames []string
}

// MakeSplitsOutput identifies the dataset_splits row that the workflow
// caller will surface back to the operator.
type MakeSplitsOutput struct {
	SplitID uuid.UUID
}

// MakeSplits delegates to splits.Make. The activity exists purely so
// the operation is observable in Temporal workflow history; the
// splits package itself has no Temporal coupling.
func (a *Activities) MakeSplits(ctx context.Context, in MakeSplitsInput) (*MakeSplitsOutput, error) {
	if in.VersionID == uuid.Nil {
		return nil, errors.New("MakeSplits: VersionID is required")
	}
	stopHB := withHeartbeats(ctx, 30*time.Second)
	defer stopHB()
	a.Logger.WithFields(logrus.Fields{
		"version_id": in.VersionID,
		"name":       in.Name,
		"salt":       in.Salt,
		"ratios":     in.Ratios,
	}).Info("make splits")
	ss, err := splits.Make(ctx, a.Store, in.VersionID, in.Ratios, in.SplitNames, in.Salt, in.Name)
	if err != nil {
		return nil, fmt.Errorf("MakeSplits: %w", err)
	}
	return &MakeSplitsOutput{SplitID: ss.ID}, nil
}

// MakeKFoldSplitsInput drives a k-fold partition. Produces k binary
// split-sets; see splits.MakeKFold for the invariant.
type MakeKFoldSplitsInput struct {
	VersionID  uuid.UUID
	K          int
	Salt       string
	NamePrefix string
}

// MakeKFoldSplitsOutput returns the IDs of every fold split-set in
// fold order.
type MakeKFoldSplitsOutput struct {
	SplitIDs []uuid.UUID
}

func (a *Activities) MakeKFoldSplits(ctx context.Context, in MakeKFoldSplitsInput) (*MakeKFoldSplitsOutput, error) {
	if in.VersionID == uuid.Nil {
		return nil, errors.New("MakeKFoldSplits: VersionID is required")
	}
	stopHB := withHeartbeats(ctx, 30*time.Second)
	defer stopHB()
	a.Logger.WithFields(logrus.Fields{
		"version_id":  in.VersionID,
		"k":           in.K,
		"salt":        in.Salt,
		"name_prefix": in.NamePrefix,
	}).Info("make kfold splits")
	folds, err := splits.MakeKFold(ctx, a.Store, in.VersionID, in.K, in.Salt, in.NamePrefix)
	if err != nil {
		return nil, fmt.Errorf("MakeKFoldSplits: %w", err)
	}
	out := &MakeKFoldSplitsOutput{SplitIDs: make([]uuid.UUID, len(folds))}
	for i, f := range folds {
		out.SplitIDs[i] = f.ID
	}
	return out, nil
}
