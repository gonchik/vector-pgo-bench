# vector-pgo-bench

Does a PGO build of [Vector](https://github.com/vectordotdev/vector) process logs faster, and does it make any pipeline slower?

This repo contains a reproducible benchmark that answers both questions. It builds Vector three times (stock, instrumented, PGO), trains the profile on one dataset, benchmarks on another, and compares stock and PGO across a matrix of pipelines. It reports throughput, CPU per event and peak memory, together with how noisy the result is.

Context: [vectordotdev/vector#15631](https://github.com/vectordotdev/vector/issues/15631). The maintainers would consider PGO for releases only with "repeatable gains across representative pipelines without meaningful regressions in others". This harness is built to produce exactly that evidence.

## Results so far

| Date | Vector | Scope | Result | Notes |
|---|---|---|---|---|
| 2026-12-02 | v0.63.0 | 1 pipeline (`parse_regex!`), 3 runs | **+11.3%** events/sec | Training and benchmark used the **same data**, so this is an upper bound. [Details and logs](results/2026-12-02-v0.63.0-regex/) |
| — | v0.63.0 | 5 pipelines, separate data, 5 runs | *pending* | Produced by `vector-pgo-bench.sh` (below) |

What we already know for sure: fat LTO + PGO builds work again on rustc ≥ 1.87 ([rust-lang/rust#115344](https://github.com/rust-lang/rust/issues/115344) is fixed), and the PGO binary is smaller (37 MB vs. 43 MB).

## Quick start

Requirements: a disposable Linux VM (Ubuntu recommended), 4+ vCPU, 8+ GB RAM, 50+ GB disk, and root or sudo. The script installs the toolchain itself.

```bash
git clone <this repo> && cd vector-pgo-bench
./vector-pgo-bench.sh smoke     # ~1 h of builds, then a few minutes of tiny runs: catches config errors
./vector-pgo-bench.sh all       # full run, reuses the builds: ~4-5 h more
cat ~/vector-pgo-bench/runs/main/results/summary.md
```

Use `tmux` or `nohup` for long runs. If anything fails, fix the cause and rerun the same command: finished phases are skipped.

## What it measures

| Pipeline (`pipelines/`) | Input | Stresses |
|---|---|---|
| `regex` | `<E 396747 tag 02.12 11:22:10.598 fn msg (from file +N)` | `parse_regex!`, the workload from #15631 |
| `json` | JSON lines | `parse_json!`, `upcase!`, `to_float!`, `del` |
| `syslog` | RFC 5424 lines | `parse_syslog!` |
| `passthrough` | regex lines | No VRL. A control for the file source and topology |
| `regex-file-sink` | regex lines | `parse_regex!` + JSON encoding + disk writes |

Per pipeline and binary, it records events/sec, CPU seconds and peak RSS for each run. `summary.md` reports mean ± sd, Δ throughput, Δ CPU per event, Δ peak RSS, and a verdict. A pipeline is called "faster" or "**REGRESSION**" only when the difference is larger than the run-to-run noise (sum of both coefficients of variation, with at least 3 runs). Otherwise it is "within noise".

## Method

1. **Builds:** the upstream `release` profile, unchanged (fat LTO, `codegen-units = 1`), with a minimal feature set (`sources-file,transforms-remap,sinks-blackhole,sinks-file`). Stock, then `-Cprofile-generate`, then `-Cprofile-use`.
2. **Validation:** every pipeline config must pass `vector validate` before anything long runs.
3. **Training:** the instrumented binary processes the **training** datasets (seed 1, 5M lines each) for every pipeline in `TRAIN_PIPELINES`. Vector is stopped with SIGINT so the profiles are flushed, then they are merged with `llvm-profdata`.
4. **Benchmark:** **separate** datasets (seed 2, 20M lines each), page cache warmed, 5 runs per binary, with the stock/PGO order alternating every run. A run ends when the file source checkpoint reaches EOF.
5. **Summary:** computed from `runs.csv`, which holds every raw run.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `WORKDIR` | `$HOME/vector-pgo-bench` | Everything is written here |
| `RUN_NAME` | `main` | Separates runs that share the same builds (`smoke` sets `smoke`) |
| `VECTOR_REF` | `v0.63.0` | Git tag or branch to build |
| `PIPELINES` | all in `pipelines/` | Pipelines to benchmark |
| `TRAIN_PIPELINES` | = `PIPELINES` | Pipelines the profile is trained on |
| `BENCH_LINES` / `TRAIN_LINES` | `20000000` / `5000000` | Dataset sizes |
| `RUNS` | `5` | Runs per binary per pipeline |
| `PIN_CPUS` | unset | `taskset` CPU list, e.g. `0-3` |
| `SWAP_GB` | `16` | Swap file to create if there is none (0 = skip) |

**Best-case comparison.** A profile trained on one pipeline only, reusing the existing builds:

```bash
RUN_NAME=regex-only TRAIN_PIPELINES=regex PIPELINES=regex ./vector-pgo-bench.sh all
```

**Adding a pipeline.** Drop a `.toml` into `pipelines/` using the placeholders `@DATA_DIR@`, `@INPUT@` and `@OUTPUT@`. If it needs a new input format, extend `format_of` and `gen_dataset` in the script.

## Layout

```
vector-pgo-bench.sh        the harness
pipelines/*.toml           pipeline configs (templates)
results/<date>-<what>/     published results, one folder per measurement

$WORKDIR/                  created on the VM
  vector/  bin/  state/            shared: source, stock + instrumented builds
  data/<train>-<bench>/            datasets, shared by runs with the same sizes
  runs/<RUN_NAME>/                 per run: logs/, results/{runs.csv,summary.md}, pgo.profdata, bin/vector-pgo
```

## Limitations

- Synthetic data. It's shaped like real logs, but it isn't production traffic.
- One host per run, on a cloud VM with possible noisy neighbours. Use `PIN_CPUS`, more `RUNS`, and repeat on another host before drawing conclusions.
- Only file → transform → blackhole/file. Network sinks (Kafka, HTTP) are not covered. They are mostly IO-bound, where PGO is not expected to help.
- EOF is detected by polling the checkpoint file, which gives about 1 s of timing granularity on multi-minute runs.

## Known issues to watch for

- On some AlmaLinux 9.0 / Rocky 9.0 cloud images, sshd stopped accepting connections under heavy build I/O, even though the VM stayed up. Ubuntu was stable.
- A fat LTO link needs a lot of memory. Keep swap available on 8 GB hosts. The script warns if `/etc/fstab` doesn't verify after it adds swap.
