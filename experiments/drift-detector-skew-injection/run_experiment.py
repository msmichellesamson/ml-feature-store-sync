"""Experiment: Drift detector sensitivity across skew types.

Question (from plan):
    How quickly and reliably does a drift detector catch the three canonical
    train/serve skew types: timing, logic, source-data?

Method (summary):
    Generate a synthetic multi-feature stream (N=10k, 5 numeric + 2 categorical)
    with a stable baseline. Replay through three skew injection modes:
      (a) timing skew  - online stream lags offline by k minutes, same dist
      (b) logic skew   - one feature silently scaled by 1.1x online
      (c) source-data  - gradual mean shift in two features over the window
    Score each with three detectors (KS, PSI, Wasserstein) across window sizes
    {500, 1000, 2000}. Report detection latency, precision/recall on a labeled
    timeline, and false-positive rate on timing-only skew.

Output:
    experiments/drift-detector-skew-injection/results.json
    experiments/drift-detector-skew-injection/detection_latency.png
    (findings.md is written by a separate step)

Read the results.json "summary" block first; the per-run detail is under "runs".
"""

import json
import os
import sys
import traceback
from dataclasses import dataclass
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
from scipy import stats
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SEED = 42
np.random.seed(SEED)

OUT_DIR = os.path.join("experiments", "drift-detector-skew-injection")

N_EVENTS = 10_000
NUMERIC_FEATURES = ["f_num_0", "f_num_1", "f_num_2", "f_num_3", "f_num_4"]
CATEGORICAL_FEATURES = ["f_cat_0", "f_cat_1"]
CAT_LEVELS = {"f_cat_0": ["a", "b", "c"], "f_cat_1": ["x", "y", "z", "w"]}
CAT_PROBS = {
    "f_cat_0": [0.5, 0.3, 0.2],
    "f_cat_1": [0.4, 0.3, 0.2, 0.1],
}

WINDOW_SIZES = [500, 1000, 2000]
# Alert thresholds - picked to be reasonable defaults matching common prod values.
KS_P_THRESH = 0.01          # alert if p-value below this
PSI_THRESH = 0.2            # classic PSI "significant shift" threshold
WASSERSTEIN_THRESH = 0.1    # in units of standardized feature


# ---------------------------------------------------------------------------
# Synthetic data generation
# ---------------------------------------------------------------------------

def generate_baseline(n: int, rng: np.random.Generator) -> pd.DataFrame:
    """Stable baseline distribution for both numeric and categorical features."""
    data = {}
    # Five numeric features with different scales / shapes
    data["f_num_0"] = rng.normal(0.0, 1.0, n)
    data["f_num_1"] = rng.normal(5.0, 2.0, n)
    data["f_num_2"] = rng.gamma(2.0, 1.5, n)
    data["f_num_3"] = rng.normal(-1.0, 0.5, n)
    data["f_num_4"] = rng.exponential(1.0, n)
    for cat in CATEGORICAL_FEATURES:
        data[cat] = rng.choice(CAT_LEVELS[cat], size=n, p=CAT_PROBS[cat])
    return pd.DataFrame(data)


def inject_timing_skew(offline: pd.DataFrame, lag_events: int) -> pd.DataFrame:
    """Online stream is simply offline shifted by `lag_events`.

    Same distribution, just a different slice. A good detector should NOT alert.
    Any alerts here are false positives by construction.
    """
    # Simulate "lag": online sees older events, so we roll forward.
    # Distribution identical; we also regenerate the tail with same RNG stream
    # to avoid artificially losing samples.
    rng = np.random.default_rng(SEED + 1)
    tail = generate_baseline(lag_events, rng)
    online = pd.concat([tail, offline.iloc[:-lag_events]], ignore_index=True)
    return online


def inject_logic_skew(offline: pd.DataFrame, feature: str, scale: float,
                      start_idx: int) -> pd.DataFrame:
    """Unit/scale bug: one feature silently multiplied by `scale` starting at start_idx."""
    online = offline.copy()
    online.loc[start_idx:, feature] = online.loc[start_idx:, feature] * scale
    return online


def inject_source_skew(offline: pd.DataFrame, features: List[str],
                       final_shift: float, start_idx: int) -> pd.DataFrame:
    """Gradual mean shift in `features` from start_idx onwards, linearly ramping
    to `final_shift` by the end of the stream."""
    online = offline.copy()
    n = len(online)
    ramp_len = n - start_idx
    ramp = np.linspace(0.0, final_shift, ramp_len)
    for f in features:
        online.loc[start_idx:, f] = online.loc[start_idx:, f].values + ramp
    return online


# ---------------------------------------------------------------------------
# Detectors
# ---------------------------------------------------------------------------

def psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    """Population Stability Index. Higher = more shift. ~0.2 is the common alert line."""
    # Build bins from expected distribution quantiles.
    quantiles = np.linspace(0, 1, bins + 1)
    edges = np.quantile(expected, quantiles)
    # Ensure strictly increasing edges
    edges = np.unique(edges)
    if len(edges) < 3:
        return 0.0
    e_counts, _ = np.histogram(expected, bins=edges)
    a_counts, _ = np.histogram(actual, bins=edges)
    e_frac = e_counts / max(e_counts.sum(), 1)
    a_frac = a_counts / max(a_counts.sum(), 1)
    # Smooth zeros
    eps = 1e-4
    e_frac = np.clip(e_frac, eps, None)
    a_frac = np.clip(a_frac, eps, None)
    return float(np.sum((a_frac - e_frac) * np.log(a_frac / e_frac)))


def ks_alert(expected: np.ndarray, actual: np.ndarray) -> Tuple[bool, float]:
    stat, p = stats.ks_2samp(expected, actual)
    return p < KS_P_THRESH, float(p)


def psi_alert(expected: np.ndarray, actual: np.ndarray) -> Tuple[bool, float]:
    v = psi(expected, actual)
    return v > PSI_THRESH, v


def wasserstein_alert(expected: np.ndarray, actual: np.ndarray) -> Tuple[bool, float]:
    # Standardize by expected std so threshold is scale-free-ish
    scale = expected.std() + 1e-8
    w = stats.wasserstein_distance(expected / scale, actual / scale)
    return w > WASSERSTEIN_THRESH, float(w)


DETECTORS = {
    "ks": ks_alert,
    "psi": psi_alert,
    "wasserstein": wasserstein_alert,
}


# ---------------------------------------------------------------------------
# Replay / evaluation
# ---------------------------------------------------------------------------

@dataclass
class RunResult:
    scenario: str
    detector: str
    window: int
    detection_idx: int          # -1 if never alerted
    n_alerts: int               # number of windows that alerted
    n_windows: int
    precision: float
    recall: float
    false_positive_rate: float


def replay(offline: pd.DataFrame, online: pd.DataFrame, window: int,
           labeled_start: int, detector_name: str) -> Tuple[List[int], List[float]]:
    """Slide windows across the online stream and score vs. offline reference.

    Returns (alert_indices, scores_per_window). An alert fires if ANY numeric
    feature trips the detector in that window.
    """
    detector = DETECTORS[detector_name]
    alerts = []
    scores = []
    step = window  # non-overlapping windows for clarity
    for start in range(0, len(online) - window + 1, step):
        end = start + window
        any_alert = False
        max_score = 0.0
        for feat in NUMERIC_FEATURES:
            exp = offline[feat].values
            act = online[feat].iloc[start:end].values
            alert, score = detector(exp, act)
            if alert:
                any_alert = True
            # normalize score direction so higher = more suspicious
            if detector_name == "ks":
                # p-value: lower is worse; invert
                norm = 1.0 - score
            else:
                norm = score
            max_score = max(max_score, norm)
        scores.append(max_score)
        if any_alert:
            alerts.append(start)
    return alerts, scores


def evaluate(alerts: List[int], n_windows: int, window: int,
             labeled_start: int, scenario_is_positive: bool
             ) -> Tuple[int, float, float, float]:
    """Compute detection latency + precision/recall.

    For scenarios with a real skew (logic, source), windows starting at or after
    labeled_start are "positive" ground truth; windows before are "negative".
    For timing-only, there are no positives; every alert is a false positive.
    """
    window_starts = [i * window for i in range(n_windows)]
    y_true = []
    y_pred = []
    for ws in window_starts:
        is_positive = scenario_is_positive and ws >= labeled_start
        y_true.append(1 if is_positive else 0)
        y_pred.append(1 if ws in alerts else 0)

    tp = sum(1 for t, p in zip(y_true, y_pred) if t == 1 and p == 1)
    fp = sum(1 for t, p in zip(y_true, y_pred) if t == 0 and p == 1)
    fn = sum(1 for t, p in zip(y_true, y_pred) if t == 1 and p == 0)
    tn = sum(1 for t, p in zip(y_true, y_pred) if t == 0 and p == 0)

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    fpr = fp / (fp + tn) if (fp + tn) > 0 else 0.0

    # Detection latency: first alert at or after labeled_start, in events
    detection_idx = -1
    if scenario_is_positive:
        for a in alerts:
            if a >= labeled_start:
                detection_idx = a - labeled_start
                break

    return detection_idx, precision, recall, fpr


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    print(f"[step 1/4] generating synthetic baseline (N={N_EVENTS})...")
    rng_off = np.random.default_rng(SEED)
    offline = generate_baseline(N_EVENTS, rng_off)

    # Build the three online streams
    print("[step 2/4] injecting skew scenarios (timing, logic, source-data)...")
    rng_on = np.random.default_rng(SEED + 100)
    online_base = generate_baseline(N_EVENTS, rng_on)  # fresh draws, same dist

    # Timing skew: just a delayed version of online_base. No distribution change.
    timing_stream = inject_timing_skew(online_base, lag_events=500)

    # Logic skew kicks in at event 4000, scaling f_num_1 by 1.1x
    logic_start = 4000
    logic_stream = inject_logic_skew(online_base, feature="f_num_1",
                                     scale=1.1, start_idx=logic_start)

    # Source-data skew: gradual mean shift in two features starting at 3000
    source_start = 3000
    source_stream = inject_source_skew(online_base,
                                       features=["f_num_0", "f_num_3"],
                                       final_shift=0.8,
                                       start_idx=source_start)

    scenarios = {
        "timing": {"stream": timing_stream, "labeled_start": None, "positive": False},
        "logic":  {"stream": logic_stream, "labeled_start": logic_start, "positive": True},
        "source": {"stream": source_stream, "labeled_start": source_start, "positive": True},
    }

    print("[step 3/4] replaying detectors across windows...")
    runs: List[RunResult] = []
    raw_scores: Dict[str, Dict[str, Dict[int, List[float]]]] = {}

    for scen_name, scen in scenarios.items():
        raw_scores[scen_name] = {}
        for det_name in DETECTORS:
            raw_scores[scen_name][det_name] = {}
            for w in WINDOW_SIZES:
                alerts, scores = replay(offline, scen["stream"], w,
                                        scen["labeled_start"] or 0, det_name)
                n_windows = len(scores)
                raw_scores[scen_name][det_name][w] = scores
                labeled_start = scen["labeled_start"] if scen["labeled_start"] is not None else 0
                det_idx, prec, rec, fpr = evaluate(
                    alerts, n_windows, w, labeled_start, scen["positive"]
                )
                runs.append(RunResult(
                    scenario=scen_name,
                    detector=det_name,
                    window=w,
                    detection_idx=det_idx,
                    n_alerts=len(alerts),
                    n_windows=n_windows,
                    precision=prec,
                    recall=rec,
                    false_positive_rate=fpr,
                ))
                print(f"  - {scen_name:>6} / {det_name:>11} / w={w:>4} "
                      f"-> alerts={len(alerts):>2}/{n_windows:<2} "
                      f"lat={det_idx:>5} prec={prec:.2f} rec={rec:.2f} fpr={fpr:.2f}")

    print("[step 4/4] writing artifacts...")

    # --- Plot: detection latency (events-to-alert) per (detector, scenario), averaged over windows
    fig, ax = plt.subplots(figsize=(8, 5))
    detector_names = list(DETECTORS.keys())
    skew_scenarios = ["logic", "source"]  # timing has no "true positive" latency
    x = np.arange(len(skew_scenarios))
    width = 0.25
    for i, det in enumerate(detector_names):
        vals = []
        for scen in skew_scenarios:
            lats = [r.detection_idx for r in runs
                    if r.scenario == scen and r.detector == det and r.detection_idx >= 0]
            vals.append(np.mean(lats) if lats else N_EVENTS)  # censored value
        ax.bar(x + i * width, vals, width, label=det)
    ax.set_xticks(x + width)
    ax.set_xticklabels(skew_scenarios)
    ax.set_ylabel("events until first true-positive alert (mean over windows)")
    ax.set_title("Detection latency by detector and skew type\n(lower is better; N_EVENTS = never)")
    ax.legend()
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    plot_path = os.path.join(OUT_DIR, "detection_latency.png")
    fig.savefig(plot_path, dpi=120)
    plt.close(fig)
    print(f"  wrote {plot_path}")

    # --- Summary
    summary: Dict = {
        "config": {
            "n_events": N_EVENTS,
            "numeric_features": NUMERIC_FEATURES,
            "categorical_features": CATEGORICAL_FEATURES,
            "window_sizes": WINDOW_SIZES,
            "ks_p_thresh": KS_P_THRESH,
            "psi_thresh": PSI_THRESH,
            "wasserstein_thresh": WASSERSTEIN_THRESH,
            "seed": SEED,
            "timing_lag_events": 500,
            "logic_feature": "f_num_1",
            "logic_scale": 1.1,
            "logic_start": logic_start,
            "source_features": ["f_num_0", "f_num_3"],
            "source_final_shift": 0.8,
            "source_start": source_start,
        },
        "headline": {},
    }

    # Aggregate per (detector, scenario) across window sizes
    for det in detector_names:
        summary["headline"][det] = {}
        for scen in scenarios:
            scen_runs = [r for r in runs if r.detector == det and r.scenario == scen]
            # mean latency across windows where we did detect
            lats = [r.detection_idx for r in scen_runs if r.detection_idx >= 0]
            mean_lat = float(np.mean(lats)) if lats else None
            summary["headline"][det][scen] = {
                "mean_detection_latency_events": mean_lat,
                "mean_precision": float(np.mean([r.precision for r in scen_runs])),
                "mean_recall": float(np.mean([r.recall for r in scen_runs])),
                "mean_false_positive_rate": float(np.mean([r.false_positive_rate for r in scen_runs])),
                "detected_in_n_window_configs": len(lats),
                "total_window_configs": len(scen_runs),
            }

    results = {
        "summary": summary,
        "runs": [r.__dict__ for r in runs],
    }
    results_path = os.path.join(OUT_DIR, "results.json")
    with open(results_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"  wrote {results_path}")

    print("done.")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"ERROR: experiment failed: {e}", file=sys.stderr)
        traceback.print_exc()
        sys.exit(1)