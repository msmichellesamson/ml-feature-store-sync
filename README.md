# ml-feature-store-sync

> A small reference implementation for studying train/serve skew in feature stores.

## The question I'm exploring

Train/serve skew — when the features your model sees in production don't match
what it was trained on — is one of the most-cited and least-solved problems in
production ML. Uber's [Michelangelo post](https://www.uber.com/blog/michelangelo-machine-learning-platform/),
[Tecton's blog](https://www.tecton.ai/blog/) posts, and Google's
[TFX documentation](https://www.tensorflow.org/tfx/guide) all describe the
same shape of bug: a feature pipeline
quietly diverges between offline (training) and online (serving), and model
quality silently degrades for weeks.

I wanted a sandbox where I could **reproduce** this kind of failure and
then **measure** different mitigations (versioning, lineage, dual-write
consistency checks) on the same workload.

## Why I care

Feature stores are infrastructure that nobody notices until they fail. When
they do fail, they fail in the worst possible way: silently, at the model
input layer, with no exception thrown. That's the same failure mode I find
most interesting across all of ML infra — slow, quiet quality degradation
rather than loud crashes.

This is also a place where **SRE practices** transfer well from web infra:
circuit breakers, dual writes with reconciliation, schema evolution rules,
canary deployments. I wanted to wire those into an ML context and see what
breaks.

## What's in here

A minimal but realistic setup:

- `src/core/feature_store.py` — Redis (online) + Postgres (offline) backed store
- `src/core/sync_engine.py` — handles dual writes, reconciliation, and
  consistency checks between the two layers
- `src/core/versioning.py` — schema versioning with backward-compatible
  evolution rules
- `src/core/drift_detector.py` — compares online vs offline feature
  distributions on a rolling window
- `src/api/` — FastAPI for feature reads/writes
- Kafka ingestion path for streaming features
- Prometheus metrics, structured logs, circuit breakers

Plus terraform for AWS, Dockerfile, docker-compose for local dev, k8s
manifests with HPA.

## What I'm finding (so far)

I haven't run a controlled study yet, but from building this:

- The **dual-write consistency problem** is the actual hard part. Either
  you write to Redis and Postgres atomically (slow, requires distributed
  transactions or a transactional outbox) or you accept eventual consistency
  and build reconciliation. I went with the latter because it's what most
  shops actually do, and I'm now sympathetic to why it generates incidents.
- Schema versioning is harder than it looks because feature definitions
  are code, not data. Renaming a feature is a migration that touches
  training, serving, and monitoring at the same time.
- Drift detection between online and offline feature distributions is
  cheap to compute but hard to interpret — most of the "drift" you see
  is actually the timing skew between batch ingestion and stream
  ingestion catching up.
- Backfill is a first-class concern that I underestimated when I started.
  Any change to a feature definition triggers a backfill, and backfill
  performance dominates everything else.
- **The choice of drift test statistic matters a lot for logic skew.** A controlled injection experiment (10k synthetic events, three skew types × three detectors × three window sizes) found that PSI — the most common production default — produced zero alerts on a 1.1× silent scale bug that KS and Wasserstein both caught immediately with perfect precision/recall. Wasserstein was the most consistent detector across all three skew types. See [`experiments/drift-detector-skew-injection/findings.md`](experiments/drift-detector-skew-injection/findings.md) for the full results table and caveats.

## What I'd do next

- **Tune thresholds per window size and re-run the injection experiment.** KS produced a ~50% false-positive rate at w=2000 on source-data skew that needs resolving before the precision/recall numbers are trustworthy — a per-window dynamic threshold is the most likely fix.
- **Test a subtler logic skew (1.02× or integer truncation).** PSI's blindness to the 1.1× scale bug may be an effect-size artifact rather than a categorical limitation of the statistic. Worth falsifying before concluding PSI is inadequate for logic bugs.
- **Add a multivariate detector (MMD or PCA-based) as a fourth baseline.** Per-feature univariate tests miss correlated drift; the source-data skew scenario injected shift on two features simultaneously and that correlation was invisible to all three current detectors.
- Replace the Postgres offline store with Iceberg + Spark to see whether
  the lakehouse pattern simplifies the dual-write problem
- Write up the operational runbook — the on-call experience for a feature
  store is what I actually want to understand
- Compare cost/complexity to using an existing managed solution (Feast,
  Tecton). Building this taught me a lot about why they make the
  tradeoffs they do.

## Status

The store works end-to-end as a single-node deployment. Multi-region
behaviour is unverified. The drift detector injection experiment has now run; threshold tuning and multivariate baselines are the immediate next steps.

## References

- Hermann & Del Balso, [*Meet Michelangelo: Uber's Machine Learning Platform*](https://www.uber.com/blog/michelangelo-machine-learning-platform/) (2017)
- Polyzotis et al., [*Data Lifecycle Challenges in Production Machine Learning: A Survey*](https://dl.acm.org/doi/10.1145/3299887.3299891) (SIGMOD Record, 2018)
- Tecton, [*What is a Feature Store?*](https://www.tecton.ai/blog/what-is-a-feature-store/) and the [Tecton blog](https://www.tecton.ai/blog/) series
- Sculley et al., [*Hidden Technical Debt in Machine Learning Systems*](https://papers.nips.cc/paper_files/paper/2015/hash/86df7dcfd896fcaf2674f757a2463eba-Abstract.html) (NeurIPS 2015)
- [Feast](https://github.com/feast-dev/feast) — the open-source feature store this project is in dialogue with
