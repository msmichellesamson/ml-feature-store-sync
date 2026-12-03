# Drift detector sensitivity across skew types

**Question.** How quickly and reliably does the existing drift detector catch the three canonical train/serve skew types — timing skew, logic skew (silent scale bug), and source-data skew (gradual distribution shift) — and does the choice of test statistic (KS, PSI, Wasserstein) matter for each?

**Method.** Generated a synthetic stream of 10,000 events (5 numeric, 2 categorical features, seed=42) from a stable baseline distribution. Replayed it through three injected skew scenarios: (a) *timing skew* — online stream lags offline by 500 events, same distribution; (b) *logic skew* — feature `f_num_1` silently scaled by 1.1× on the online side starting at event 4,000; (c) *source-data skew* — gradual mean shift of 0.8σ on two features starting at event 3,000. Each scenario was evaluated against three detectors (KS at p<0.01, PSI at threshold 0.2, Wasserstein at threshold 0.1) across window sizes {500, 1000, 2000}. Metrics: detection latency (events from injection to first alert), precision/recall on a labeled alert timeline, and false-positive rate on the timing-only scenario.

**Results.**

| Skew type | Detector | Detected? | Mean latency (events) | Mean precision | Mean recall | Mean FPR |
|---|---|---|---|---|---|---|
| Timing | KS | No | — | 0.00 | 0.00 | 0.050 |
| Timing | PSI | No | — | 0.00 | 0.00 | 0.000 |
| Timing | Wasserstein | No | — | 0.00 | 0.00 | 0.050 |
| Logic | KS | Yes (3/3 windows) | 0 | 1.00 | 1.00 | 0.000 |
| Logic | PSI | No (0/3 windows) | — | 0.00 | 0.00 | 0.000 |
| Logic | Wasserstein | Yes (3/3 windows) | 0 | 1.00 | 1.00 | 0.000 |
| Source-data | KS | Yes (3/3 windows) | 500 | 0.917 | 0.976 | 0.167 |
| Source-data | PSI | Yes (3/3 windows) | 1500 | 1.00 | 0.833 | 0.000 |
| Source-data | Wasserstein | Yes (3/3 windows) | 500 | 1.00 | 0.976 | 0.000 |

The KS FPR on timing skew comes from small-window (500, 1000) runs — 1 spurious alert each. The w=2000 KS run produced zero false positives, suggesting the spurious alerts are sampling noise at smaller windows. The Wasserstein FPR on timing is similarly driven by the w=500 run (3/20 windows triggered). PSI produced no false positives on timing at any window size.

**Takeaways.**

- **The original intuition held for timing skew, partially.** None of the detectors *reliably* flagged timing skew as drift — which is correct behavior. The 5% FPR on KS and Wasserstein at w=500 looks like normal Type I error at p<0.01 significance level across 20 windows, not a systematic problem. PSI at 0% FPR is cleaner but that cleanliness comes at a cost (see logic skew).

- **PSI is blind to a 10% scale bug.** Logic skew (1.1× scaling) produced zero alerts from PSI across all window sizes, while KS and Wasserstein caught it immediately (zero-event latency) with perfect precision/recall. This is the most operationally significant finding: PSI is commonly deployed in production ML monitoring, and a 10% unit-conversion error is a realistic failure mode. If your stack only runs PSI, you will not catch this.

- **KS on source-data skew has a false-positive problem at large windows.** At w=2000, KS reported a 50% FPR (the pre-shift baseline windows apparently accumulated enough drift to cross the threshold). This warrants inspection — it may mean the KS threshold needs tuning relative to window size, or that the 0.8σ shift is large enough that the detector is correctly picking up early signal in the reference window boundary. It's not clean either way.

- **Wasserstein is the most consistent across all three scenarios** in this setup: it matched KS on logic and source-data, matched PSI's timing FPR behavior at large windows, and had no precision drops. Whether this holds under subtler shifts or different feature types is not established here.

**Limitations.**

- **Single seed, synthetic data.** All distributions are Gaussian (numeric) or fixed-probability categorical. Real feature distributions have heavier tails, correlations, and seasonality that will change the FPR/recall tradeoffs substantially. These numbers should not be treated as calibrated thresholds for a production deployment.

- **Single feature affected per scenario.** Logic skew was injected on one of five numeric features; source-data skew on two. Detectors run per-feature and alert if any feature triggers. Multi-feature joint drift, or drift in a low-signal feature with high-variance others, is not tested.

- **Thresholds were not tuned.** KS p<0.01, PSI 0.2, and Wasserstein 0.1 are standard defaults. The KS large-window FPR result in particular suggests that at least KS threshold should be a function of window size, not a constant. This experiment doesn't distinguish "wrong detector" from "wrong threshold."

**Next steps.**

- **Tune thresholds per window size and re-run.** The KS large-window FPR artifact is worth resolving before drawing stronger conclusions — a Bonferroni-style correction or a per-window dynamic threshold would clean this up and make the precision/recall curves more interpretable.

- **Test a subtler logic skew.** 1.1× scaling is fairly detectable. Try 1.02× or a rounding/truncation bug (integer cast on a float feature). PSI's blindness might be a property of the effect size rather than the test statistic — worth falsifying that before concluding PSI is categorically inadequate for logic bugs.

- **Add a multivariate detector as a fourth baseline.** Per-feature univariate tests miss correlated drift between features. A PCA-based monitor or MMD (maximum mean discrepancy) would catch distribution shifts that are invisible in individual feature marginals and would change the comparison picture for source-data skew, which injected correlated shift on two features simultaneously.

---

*Experiment ran in 5.4s. Synthetic data, single seed. Results written to `results.json` and `detection_latency.png`. This experiment was designed and executed with AI assistance; methods and interpretation reviewed by the author.*
