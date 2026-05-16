"""evolve kernel evaluator — single-task CLI entry.

Invoked by the Go EvaluateActivity (evolve/activities/evaluate.go) as a
subprocess per candidate. Loads a reference PyTorch task definition +
a candidate (a Python file exporting a class named ``ModelNew``), runs
correctness trials against the reference's outputs, times both on the
GPU, and emits a single JSON line on stdout.

CLI:
    python run.py \
      --candidate path/to/candidate.py \
      --task     path/to/task.py \
      [--n-correctness 3] [--n-trial 100] [--seed 13] \
      [--hardware blackwell]

JSON output schema (one line on stdout):
    {
      "compiled":  bool,
      "correct":   bool,
      "speedup":   float | null,   # ref_ms / cand_ms (>1 = faster)
      "metrics":   {ref_ms, cand_ms, tolerance, n_correctness, n_trial},
      "artifacts": {error?, stderr_tail?, hardware}
    }

Stderr carries human-readable progress logs and is captured by the Go
caller as the activity's artifact blob.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import pathlib
import random
import sys
import time
import traceback
from typing import Any

import numpy as np
import torch
from torch import nn

# Triton's do_bench is the de facto kernel-timing primitive used by KB
# and METR alike. Imported lazily so a Triton-less env can at least
# produce a deterministic failure JSON instead of crashing on import.
try:
    from triton.testing import do_bench  # type: ignore
    HAVE_TRITON = True
except Exception:  # noqa: BLE001 — top-level guard
    do_bench = None  # type: ignore
    HAVE_TRITON = False


ATOL = 1e-2
RTOL = 1e-2


def set_seed(seed: int) -> None:
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)
    random.seed(seed)
    np.random.seed(seed)


def load_module_from_path(path: pathlib.Path, name: str | None = None):
    name = name or path.stem
    spec = importlib.util.spec_from_file_location(name, str(path))
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load spec for {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def instantiate(mod, init_inputs):
    """Build a Model (reference) or ModelNew (candidate) instance.

    KernelBench tasks export a class named ``Model``; candidates export
    ``ModelNew``. Falls back to ``Model`` for candidates that didn't
    rename, since some seed candidates are just the reference verbatim.
    """
    cls = getattr(mod, "ModelNew", None) or getattr(mod, "Model", None)
    if cls is None:
        raise AttributeError(f"module {mod.__name__} has neither ModelNew nor Model")
    return cls(*init_inputs)


def to_device(args, device):
    out = []
    for a in args:
        if isinstance(a, torch.Tensor):
            out.append(a.to(device))
        else:
            out.append(a)
    return out


def check_correctness(ref_model, cand_model, get_inputs, n_correctness, device, atol, rtol):
    """Run n_correctness trials, comparing candidate outputs to reference.

    Returns (ok, last_error). Mismatched shapes, NaNs, infs, or out-of-
    tolerance values all flip ok to False. Exceptions bubble up as
    last_error.
    """
    for trial in range(n_correctness):
        try:
            inputs = to_device(get_inputs(), device)
            with torch.no_grad():
                ref_out = ref_model(*inputs)
                cand_out = cand_model(*inputs)
        except Exception:  # noqa: BLE001 — surface to caller via JSON
            return False, traceback.format_exc()

        if not isinstance(ref_out, tuple):
            ref_out = (ref_out,)
            cand_out = (cand_out,)

        if len(ref_out) != len(cand_out):
            return False, f"output arity mismatch: ref={len(ref_out)} cand={len(cand_out)}"

        for i, (r, c) in enumerate(zip(ref_out, cand_out)):
            if not isinstance(c, torch.Tensor):
                return False, f"output[{i}] not a tensor on trial {trial}"
            if r.shape != c.shape:
                return False, f"output[{i}] shape mismatch on trial {trial}: ref={tuple(r.shape)} cand={tuple(c.shape)}"
            if torch.isnan(c).any() or torch.isinf(c).any():
                return False, f"output[{i}] has NaN or Inf on trial {trial}"
            if not torch.allclose(r, c, atol=atol, rtol=rtol):
                diff = (r - c).abs().max().item()
                return False, f"output[{i}] mismatch on trial {trial}: max_abs_diff={diff:.6g}"
    return True, None


def measure_time_ms(model, get_inputs, device, n_trial) -> float:
    """Median wall-clock per call in milliseconds. do_bench handles
    warmup, L2 cache flushing, and quantile reduction internally.
    """
    if not HAVE_TRITON:
        # Fallback: hand-rolled CUDA-event timing. Less robust against
        # noise but doesn't pull in triton.
        torch.cuda.synchronize(device)
        inputs = to_device(get_inputs(), device)
        # warmup
        for _ in range(5):
            with torch.no_grad():
                model(*inputs)
        torch.cuda.synchronize(device)
        start = torch.cuda.Event(enable_timing=True)
        end = torch.cuda.Event(enable_timing=True)
        times = []
        for _ in range(n_trial):
            torch.cuda.synchronize(device)
            start.record()
            with torch.no_grad():
                model(*inputs)
            end.record()
            torch.cuda.synchronize(device)
            times.append(start.elapsed_time(end))
        return float(np.median(times))

    inputs = to_device(get_inputs(), device)

    def run():
        with torch.no_grad():
            model(*inputs)

    return float(do_bench(run, rep=400, warmup=50, quantiles=(0.5,)))


def evaluate(
    task_path: pathlib.Path,
    candidate_path: pathlib.Path,
    n_correctness: int,
    n_trial: int,
    seed: int,
    hardware: str,
) -> dict[str, Any]:
    if not torch.cuda.is_available():
        return _err(
            compiled=False,
            error="no CUDA device visible",
            hardware=hardware,
        )

    device = torch.device("cuda:0")
    torch.cuda.set_device(device)

    set_seed(seed)

    # Load the reference task.
    try:
        ref_mod = load_module_from_path(task_path, name="task_ref")
    except Exception:  # noqa: BLE001
        return _err(compiled=False, error="reference task failed to load:\n" + traceback.format_exc(), hardware=hardware)

    try:
        get_inputs = ref_mod.get_inputs
        get_init_inputs = ref_mod.get_init_inputs
    except AttributeError:
        return _err(compiled=False, error="reference task missing get_inputs / get_init_inputs", hardware=hardware)

    try:
        with torch.device(device):
            ref_model = instantiate(ref_mod, get_init_inputs()).to(device).eval()
    except Exception:  # noqa: BLE001
        return _err(compiled=False, error="reference task instantiation failed:\n" + traceback.format_exc(), hardware=hardware)

    # Load the candidate.
    try:
        cand_mod = load_module_from_path(candidate_path, name="candidate")
    except Exception:  # noqa: BLE001
        return _err(compiled=False, error="candidate compile/import failed:\n" + traceback.format_exc(), hardware=hardware)

    try:
        with torch.device(device):
            cand_model = instantiate(cand_mod, get_init_inputs()).to(device).eval()
    except Exception:  # noqa: BLE001
        return _err(
            compiled=True,
            error="candidate instantiation failed:\n" + traceback.format_exc(),
            hardware=hardware,
        )

    # Correctness.
    set_seed(seed)
    ok, err = check_correctness(ref_model, cand_model, get_inputs, n_correctness, device, ATOL, RTOL)
    if not ok:
        return _err(
            compiled=True,
            correct=False,
            error=err or "correctness check failed",
            hardware=hardware,
            metrics={"n_correctness": n_correctness, "tolerance": ATOL},
        )

    # Timing.
    set_seed(seed)
    try:
        ref_ms = measure_time_ms(ref_model, get_inputs, device, n_trial)
        cand_ms = measure_time_ms(cand_model, get_inputs, device, n_trial)
    except Exception:  # noqa: BLE001
        return _err(
            compiled=True,
            correct=True,
            error="timing failed:\n" + traceback.format_exc(),
            hardware=hardware,
        )

    speedup = ref_ms / cand_ms if cand_ms > 0 else None

    return {
        "compiled": True,
        "correct": True,
        "speedup": speedup,
        "metrics": {
            "ref_ms": ref_ms,
            "cand_ms": cand_ms,
            "tolerance": ATOL,
            "n_correctness": n_correctness,
            "n_trial": n_trial,
        },
        "artifacts": {
            "hardware": hardware,
            "torch": torch.__version__,
            "have_triton": HAVE_TRITON,
            "device_name": torch.cuda.get_device_name(0),
        },
    }


def _err(
    *,
    compiled: bool,
    correct: bool = False,
    error: str,
    hardware: str,
    metrics: dict | None = None,
) -> dict[str, Any]:
    return {
        "compiled": compiled,
        "correct": correct,
        "speedup": None,
        "metrics": metrics or {},
        "artifacts": {
            "hardware": hardware,
            "error": error,
            "torch": torch.__version__ if "torch" in sys.modules else "unloaded",
            "have_triton": HAVE_TRITON,
        },
    }


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candidate", required=True, type=pathlib.Path)
    p.add_argument("--task",      required=True, type=pathlib.Path)
    p.add_argument("--n-correctness", type=int, default=3)
    p.add_argument("--n-trial",       type=int, default=100)
    p.add_argument("--seed",          type=int, default=13)
    p.add_argument("--hardware",      type=str, default="unknown")
    args = p.parse_args()

    started = time.time()
    result = evaluate(
        task_path=args.task,
        candidate_path=args.candidate,
        n_correctness=args.n_correctness,
        n_trial=args.n_trial,
        seed=args.seed,
        hardware=args.hardware,
    )
    result["metrics"]["wall_seconds"] = time.time() - started

    json.dump(result, sys.stdout)
    sys.stdout.write("\n")
    sys.stdout.flush()
    return 0 if result.get("compiled") else 1


if __name__ == "__main__":
    raise SystemExit(main())
