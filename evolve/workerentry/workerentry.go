// Package workerentry wires the evolve subsystem onto a Temporal
// worker. Both the standalone evo-worker binary and the umbrella's
// planned consolidated adamaton-worker call Register(...) to install
// the smoke / evaluate / evolution workflows and their activities.
//
// Lifted from evolve/cmd/evo-worker/main.go (the inline
// w.RegisterWorkflow / w.RegisterActivity block at lines 81-109 of
// the pre-extraction main) so the registration logic is reachable
// from binaries other than this command.
package workerentry

import (
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/worker"

	"github.com/sirus20x6/adamaton-core/octen"
	"github.com/sirus20x6/adamaton-evolve/evolve/activities"
	"github.com/sirus20x6/adamaton-evolve/evolve/store"
	"github.com/sirus20x6/adamaton-evolve/evolve/workflows"
)

// Deps groups every dependency the evolve registration helpers need.
// Callers (evo-worker main.go or the unified adamaton-worker) resolve
// env-driven config and construct the octen client themselves; this
// package stays pure-Go so it's testable without a live network or
// filesystem.
//
// EvaluatorDir / PythonBin / KernelRemote configure
// KernelEvaluatorActivities. KernelRemote==""  selects local subprocess
// execution; a non-empty value runs the evaluator over SSH on that host.
// OpenCodeBin / MutateModel configure MutateActivities (the mutator
// shells out to opencode). DRBaseURL is the deepresearch base used by
// MemoryActivities for shared evo.insights writes (empty disables).
type Deps struct {
	Store  *store.Store
	Octen  *octen.Client
	Logger *logrus.Logger

	EvaluatorDir string
	PythonBin    string
	KernelRemote string
	OpenCodeBin  string
	MutateModel  string
	DRBaseURL    string
}

// Register installs the smoke / evaluate / evolution workflows and
// every activity struct (Smoke / Persist / Sample / KernelEvaluator /
// Mutate / Memory) onto w. Workflow / activity registration calls do
// not return errors at the SDK level, so this function does not either.
func Register(w worker.Worker, d Deps) {
	w.RegisterWorkflow(workflows.SmokeWorkflow)
	w.RegisterWorkflow(workflows.EvaluateWorkflow)
	w.RegisterWorkflow(workflows.EvolutionWorkflow)
	w.RegisterWorkflow(workflows.EmbedBacklogWorkflow)
	w.RegisterWorkflow(workflows.PurgeJobsWorkflow)
	w.RegisterWorkflow(workflows.CleanupWorkersWorkflow)
	w.RegisterWorkflow(workflows.AnalyzeDistillCandidatesWorkflow)

	w.RegisterActivity(&activities.SmokeActivities{Store: d.Store, Logger: d.Logger})
	w.RegisterActivity(&activities.PersistActivities{Store: d.Store, Logger: d.Logger})
	w.RegisterActivity(&activities.SampleActivities{Store: d.Store, Logger: d.Logger})
	w.RegisterActivity(&activities.KernelEvaluatorActivities{
		DefaultEvaluatorDir: d.EvaluatorDir,
		DefaultPythonBin:    d.PythonBin,
		RemoteHost:          d.KernelRemote,
		Logger:              d.Logger,
	})
	w.RegisterActivity(&activities.MutateActivities{
		OpenCodeBin:  d.OpenCodeBin,
		DefaultModel: d.MutateModel,
		Logger:       d.Logger,
	})
	w.RegisterActivity(&activities.MemoryActivities{
		Store:     d.Store,
		Octen:     d.Octen,
		DRBaseURL: d.DRBaseURL,
		Logger:    d.Logger,
	})
	w.RegisterActivity(&activities.MaintenanceActivities{Store: d.Store, Logger: d.Logger})
}
