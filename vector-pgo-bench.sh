#!/usr/bin/env bash
# vector-pgo-bench: does Profile-Guided Optimization make Vector faster, and where does it hurt?
#
# Builds Vector three times (stock, instrumented, PGO), trains the profile on a TRAINING
# dataset, then benchmarks stock vs. PGO on a separate BENCHMARK dataset across a matrix
# of pipelines. Every phase is resumable: finished phases leave a marker and are skipped.
#
# Usage:
#   ./vector-pgo-bench.sh smoke        tiny end-to-end run (minutes after the builds) to catch config errors
#   ./vector-pgo-bench.sh all          full run
#   ./vector-pgo-bench.sh status       progress of the current run
#   ./vector-pgo-bench.sh <phase>      run one phase
#
# Phases: setup clone datasets stock validate instrument train pgo bench summary
#   shared by all runs:   setup clone stock instrument          ($WORKDIR)
#   shared by data size:  datasets                              ($WORKDIR/data/<train>-<bench>)
#   per run:              validate train pgo bench summary      ($WORKDIR/runs/$RUN_NAME)
# so `smoke`, the full run and e.g. a regex-only profile all reuse the same two builds.
#
# Tunables (environment variables):
#   WORKDIR           working directory                     (default: $HOME/vector-pgo-bench)
#   RUN_NAME          name of this run                      (default: main; `smoke` sets smoke)
#   VECTOR_REF        git tag/branch to build               (default: v0.63.0)
#   PIPELINES         pipelines to benchmark                (default: all in ./pipelines)
#   TRAIN_PIPELINES   pipelines used to train the profile   (default: same as PIPELINES)
#   BENCH_LINES       lines per benchmark dataset           (default: 20000000)
#   TRAIN_LINES       lines per training dataset            (default: 5000000)
#   RUNS              runs per binary per pipeline          (default: 5)
#   PIN_CPUS          CPU list for taskset, e.g. 0-3        (default: unset, no pinning)
#   SWAP_GB           swap file to create if none exists    (default: 16, 0 = skip)
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
WORKDIR=${WORKDIR:-$HOME/vector-pgo-bench}
RUN_NAME=${RUN_NAME:-main}
VECTOR_REF=${VECTOR_REF:-v0.63.0}
PIPELINE_DIR=${PIPELINE_DIR:-$SCRIPT_DIR/pipelines}
PIPELINES=${PIPELINES:-$(cd "$PIPELINE_DIR" && ls *.toml | sed 's/\.toml$//' | tr '\n' ' ')}
TRAIN_PIPELINES=${TRAIN_PIPELINES:-$PIPELINES}
BENCH_LINES=${BENCH_LINES:-20000000}
TRAIN_LINES=${TRAIN_LINES:-5000000}
RUNS=${RUNS:-5}
PIN_CPUS=${PIN_CPUS:-}
SWAP_GB=${SWAP_GB:-16}
FEATURES=${FEATURES:-sources-file,transforms-remap,sinks-blackhole,sinks-file}

SUDO=""; [[ $EUID -ne 0 ]] && SUDO=sudo

# shared
SRC=$WORKDIR/vector
BIN=$WORKDIR/bin                       # vector-stock, vector-instrumented
STATE=$WORKDIR/state
# per data size
DATA=$WORKDIR/data/$TRAIN_LINES-$BENCH_LINES
# per run
RUNDIR=$WORKDIR/runs/$RUN_NAME
RUN_STATE=$RUNDIR/state
LOGS=$RUNDIR/logs
RESULTS=$RUNDIR/results
PROF_RAW=$RUNDIR/pgo-raw
PROFDATA=$RUNDIR/pgo.profdata
PGO_BIN=$RUNDIR/bin/vector-pgo
CSV=$RESULTS/runs.csv

export PATH=$HOME/.cargo/bin:$PATH
export CARGO_NET_RETRY=5

log() { mkdir -p "$LOGS"; echo "[$(date '+%F %T')] [$RUN_NAME] $*" | tee -a "$LOGS/harness.log"; }
die() { log "FATAL: $*"; exit 1; }

# ---------------------------------------------------------------------------
# helpers

format_of() {  # pipeline -> dataset format
  case "$1" in
    json) echo json ;;
    syslog) echo syslog ;;
    *) echo regex ;;   # regex, passthrough, regex-file-sink
  esac
}

all_formats() { for p in $PIPELINES $TRAIN_PIPELINES; do format_of "$p"; done | sort -u; }

# gen_dataset <format> <lines> <seed> <outfile>
gen_dataset() {
  local fmt=$1 n=$2 seed=$3 out=$4
  awk -v fmt="$fmt" -v n="$n" -v seed="$seed" 'BEGIN {
    split("E W D", lv, " "); split("error warn debug", lvw, " ");
    split("point.server.session core.engine.loop io.worker.pool net.channel.recv db.cache.flush", tg, " ");
    split("processCall handleEvent onMessage flushBuffer readFrame dispatch encodeReply", fn, " ");
    split("We_need_to_generate_the_solid_state_GB_interface! Synthesize_the_solid_state_HTTP_card! Use_the_neural_CSS_card_then_you_can_parse_the_mobile_matrix!", ms, " ");
    split("session.cpp engine.rs io.go conn.py lib.c", sf, " ");
    split("api-01 api-02 worker-01 worker-02 edge-01", hs, " ");
    srand(seed);
    for (i = 0; i < n; i++) {
      l = int(rand()*3)+1; t = int(rand()*5)+1; f = int(rand()*7)+1; m = int(rand()*3)+1; s = int(rand()*5)+1;
      sec = int(rand()*60); ns = int(rand()*999999999); th = int(rand()*999000)+1000; ln = int(rand()*5000)+1;
      if (fmt == "regex") {
        printf "<%s %d %s 02.12 11:22:%02d.%09d %s %s (from %s +%d)\n", lv[l], th, tg[t], sec, ns, fn[f], ms[m], sf[s], ln;
      } else if (fmt == "json") {
        printf "{\"ts\":\"2026-12-02T11:22:%02d.%09dZ\",\"level\":\"%s\",\"thread\":%d,\"tag\":\"%s\",\"fn\":\"%s\",\"msg\":\"%s\",\"file\":\"%s\",\"line\":%d,\"latency_ms\":%d}\n", sec, ns, lvw[l], th, tg[t], fn[f], ms[m], sf[s], ln, int(rand()*2000);
      } else {
        printf "<%d>1 2026-12-02T11:22:%02d.%06dZ %s %s %d ID%d - %s %s (from %s +%d)\n", 128 + l + 2, sec, int(ns/1000), hs[s], tg[t], th, f, fn[f], ms[m], sf[s], ln;
      }
    }
  }' > "$out"
}

# render_config <pipeline> <train|bench> <outfile>
render_config() {
  local p=$1 set=$2 out=$3
  [[ -f $PIPELINE_DIR/$p.toml ]] || die "no pipeline config: $PIPELINE_DIR/$p.toml"
  sed -e "s|@DATA_DIR@|$RUNDIR/dd|" \
      -e "s|@INPUT@|$DATA/$(format_of "$p")-$set.log|" \
      -e "s|@OUTPUT@|$RUNDIR/out/$p.out|" \
      "$PIPELINE_DIR/$p.toml" > "$out"
}

checkpoint_pos() {  # prints the file source read position, or nothing
  grep -ho '"position":[0-9]*' "$1"/*/checkpoints.json 2>/dev/null | head -1 | cut -d: -f2 || true
}

# run_vector <binary> <config> <input file> <stderr log>
# Runs until the file source checkpoint reaches EOF, then stops Vector with SIGINT.
# Sets globals: RUN_ELAPSED (s), RUN_CPU (s), RUN_RSS_KB.
run_vector() {
  local bin=$1 cfg=$2 input=$3 errlog=$4
  local dd=$RUNDIR/dd size pid t0 t_end pos ticks stat_line
  size=$(stat -c %s "$input")
  ticks=$(getconf CLK_TCK)
  rm -rf "$dd" "$RUNDIR/out"; mkdir -p "$dd" "$RUNDIR/out"
  local pin=()
  [[ -n $PIN_CPUS ]] && pin=(taskset -c "$PIN_CPUS")
  t0=$(date +%s.%N)
  ${pin[@]+"${pin[@]}"} "$bin" -q -c "$cfg" > /dev/null 2>> "$errlog" &
  pid=$!
  t_end=""
  RUN_CPU=0; RUN_RSS_KB=0
  while kill -0 "$pid" 2>/dev/null; do
    pos=$(checkpoint_pos "$dd")
    if [[ -n $pos && $pos -ge $size ]]; then
      t_end=$(date +%s.%N)
      # sample CPU time and peak RSS before stopping (fields 14/15 of /proc/pid/stat = utime/stime)
      stat_line=$(cat "/proc/$pid/stat" 2>/dev/null || true)
      [[ -n $stat_line ]] && RUN_CPU=$(echo "$stat_line" | awk -v t="$ticks" '{sub(/^.*\) /, ""); printf "%.2f", ($12 + $13) / t}')
      RUN_RSS_KB=$(awk '/^VmHWM:/ {print $2}' "/proc/$pid/status" 2>/dev/null || echo 0)
      break
    fi
    sleep 0.5
  done
  kill -INT "$pid" 2>/dev/null || true
  for _ in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  [[ -n $t_end ]] || { tail -5 "$errlog" >&2; die "vector exited before reaching EOF ($cfg)"; }
  RUN_ELAPSED=$(awk -v a="$t0" -v b="$t_end" 'BEGIN { printf "%.3f", b - a }')
}

profdata_bin() {
  local p
  p=$(ls "$(rustc --print sysroot)"/lib/rustlib/*/bin/llvm-profdata 2>/dev/null | head -1 || true)
  [[ -x $p ]] && echo "$p"
}

# cargo_build <tag> <dest binary> [RUSTFLAGS]
cargo_build() {
  local tag=$1 dest=$2 flags=${3:-}
  log "build $tag (RUSTFLAGS='${flags}')"
  rm -rf "$SRC/target/release"
  ( cd "$SRC" && RUSTFLAGS="$flags" cargo build --release --no-default-features --features "$FEATURES" ) \
    > "$LOGS/build-$tag.log" 2>&1 || { tail -30 "$LOGS/build-$tag.log"; die "build $tag failed"; }
  mkdir -p "$(dirname "$dest")"
  cp "$SRC/target/release/vector" "$dest"
  log "build $tag ok: $(du -h "$dest" | cut -f1)"
}

# ---------------------------------------------------------------------------
# phases

phase_setup() {
  log "setup: packages, rustup, llvm-tools, swap"
  if [[ $SWAP_GB -gt 0 ]] && ! swapon --show --noheadings | grep -q .; then
    $SUDO fallocate -l "${SWAP_GB}G" /swapfile && $SUDO chmod 600 /swapfile && $SUDO mkswap /swapfile >/dev/null && $SUDO swapon /swapfile
    grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' | $SUDO tee -a /etc/fstab >/dev/null
    $SUDO findmnt --verify >/dev/null 2>&1 || log "WARNING: 'findmnt --verify' reports problems in /etc/fstab; check it before rebooting"
  fi
  if command -v apt-get >/dev/null; then
    $SUDO apt-get update -qq && $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq gcc g++ git make perl protobuf-compiler util-linux >> "$LOGS/packages.log" 2>&1
  elif command -v dnf >/dev/null; then
    $SUDO dnf install -y -q gcc gcc-c++ git make perl protobuf-compiler util-linux >> "$LOGS/packages.log" 2>&1
  else
    die "need apt-get or dnf"
  fi
  if ! command -v rustup >/dev/null; then
    curl -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile minimal >> "$LOGS/rustup.log" 2>&1
  fi
  rustup component add llvm-tools-preview >> "$LOGS/rustup.log" 2>&1
  profdata_bin >/dev/null || die "llvm-profdata not found"
  local major minor
  IFS=. read -r major minor _ <<< "$(rustc --version | awk '{print $2}')"
  (( major > 1 || minor >= 87 )) || die "rustc >= 1.87 required for fat LTO + PGO (rust-lang/rust#115344)"
}

phase_clone() {
  log "clone vector $VECTOR_REF"
  rm -rf "$SRC"
  git clone --quiet --depth 1 --branch "$VECTOR_REF" https://github.com/vectordotdev/vector.git "$SRC"
  local f
  for f in ${FEATURES//,/ }; do
    grep -q "^$f = " "$SRC/Cargo.toml" || die "feature '$f' not found in $VECTOR_REF Cargo.toml"
  done
}

phase_datasets() {
  mkdir -p "$DATA"
  local fmt
  for fmt in $(all_formats); do
    if [[ -s $DATA/$fmt-train.log && -s $DATA/$fmt-bench.log ]]; then log "dataset $fmt: exists"; continue; fi
    log "dataset $fmt: train $TRAIN_LINES lines (seed 1), bench $BENCH_LINES lines (seed 2)"
    gen_dataset "$fmt" "$TRAIN_LINES" 1 "$DATA/$fmt-train.log"
    gen_dataset "$fmt" "$BENCH_LINES" 2 "$DATA/$fmt-bench.log"
  done
  du -h "$DATA"/* | tee -a "$LOGS/harness.log"
}

phase_stock()      { cargo_build stock "$BIN/vector-stock"; }
phase_instrument() { cargo_build instrumented "$BIN/vector-instrumented" "-Cprofile-generate=$WORKDIR/pgo-build-noise"; }

# Catch VRL and config errors before spending hours: every pipeline must pass `vector validate`.
phase_validate() {
  local p cfg failed=0
  for p in $(echo "$PIPELINES $TRAIN_PIPELINES" | tr ' ' '\n' | sort -u); do
    cfg=$RUNDIR/cfg-validate-$p.toml
    render_config "$p" bench "$cfg"
    if "$BIN/vector-stock" validate --no-environment "$cfg" > "$LOGS/validate-$p.log" 2>&1; then
      log "validate $p: ok"
    else
      log "validate $p: FAILED"; sed 's/^/    /' "$LOGS/validate-$p.log" | tail -20; failed=1
    fi
  done
  [[ $failed -eq 0 ]] || die "pipeline configs failed validation (see $LOGS/validate-*.log)"
}

phase_train() {
  rm -rf "$PROF_RAW"; mkdir -p "$PROF_RAW"
  local p cfg n
  for p in $TRAIN_PIPELINES; do
    cfg=$RUNDIR/cfg-train-$p.toml
    render_config "$p" train "$cfg"
    log "train on $p ($TRAIN_LINES lines, training dataset)"
    LLVM_PROFILE_FILE="$PROF_RAW/vector-%p-%m.profraw" \
      run_vector "$BIN/vector-instrumented" "$cfg" "$DATA/$(format_of "$p")-train.log" "$LOGS/train-$p.err"
    log "train $p: ${RUN_ELAPSED}s"
  done
  n=$(find "$PROF_RAW" -name '*.profraw' | wc -l)
  [[ $n -gt 0 ]] || die "no .profraw files written (was Vector stopped with SIGINT?)"
  "$(profdata_bin)" merge -o "$PROFDATA" "$PROF_RAW"/*.profraw
  sha256sum "$PROFDATA" | sed "s|$RUNDIR/||" > "$RESULTS/pgo.profdata.sha256"
  log "merged $n profiles -> $(du -h "$PROFDATA" | cut -f1)"
}

phase_pgo() {
  [[ -s $PROFDATA ]] || die "missing $PROFDATA (run train first)"
  cargo_build pgo "$PGO_BIN" "-Cprofile-use=$PROFDATA"
}

phase_bench() {
  [[ -f $CSV ]] || echo "pipeline,binary,run,lines,elapsed_s,eps,cpu_s,peak_rss_kb" > "$CSV"
  local p run b bin order input cfg eps
  for p in $PIPELINES; do
    input=$DATA/$(format_of "$p")-bench.log
    cfg=$RUNDIR/cfg-bench-$p.toml
    render_config "$p" bench "$cfg"
    cat "$input" > /dev/null   # warm the page cache the same way for both binaries
    for run in $(seq 1 "$RUNS"); do
      # alternate the order (stock first on odd runs, pgo first on even) to spread drift
      if (( run % 2 )); then order="stock pgo"; else order="pgo stock"; fi
      for b in $order; do
        grep -q "^$p,$b,$run," "$CSV" && continue   # resume
        if [[ $b == pgo ]]; then bin=$PGO_BIN; else bin=$BIN/vector-stock; fi
        run_vector "$bin" "$cfg" "$input" "$LOGS/bench-$p-$b-$run.err"
        eps=$(awk -v n="$BENCH_LINES" -v t="$RUN_ELAPSED" 'BEGIN { printf "%.0f", n / t }')
        echo "$p,$b,$run,$BENCH_LINES,$RUN_ELAPSED,$eps,$RUN_CPU,$RUN_RSS_KB" >> "$CSV"
        log "bench $p $b run$run: $eps ev/s, cpu ${RUN_CPU}s, rss ${RUN_RSS_KB} kB"
        sleep 2
      done
    done
  done
}

phase_summary() {
  {
    echo "# Vector PGO benchmark summary ($RUN_NAME)"
    echo
    echo "- Vector: $VECTOR_REF ($(git -C "$SRC" rev-parse HEAD 2>/dev/null || echo '?'))"
    echo "- rustc: $(rustc --version 2>/dev/null || echo '?')"
    echo "- Host: $(nproc) vCPU, $(awk '/MemTotal/ {printf "%.1f GB", $2/1048576}' /proc/meminfo), $(. /etc/os-release && echo "$PRETTY_NAME"), kernel $(uname -r)"
    echo "- CPU: $(awk -F': ' '/model name/ {print $2; exit}' /proc/cpuinfo)"
    echo "- Profile trained on: $TRAIN_PIPELINES ($TRAIN_LINES lines each, seed 1)"
    echo "- Benchmark: $BENCH_LINES lines per pipeline, seed 2 (no overlap with training data), $RUNS runs per binary, order alternated"
    echo "- CPU pinning: ${PIN_CPUS:-none}"
    echo
    echo "| Pipeline | Stock ev/s (mean ± sd) | PGO ev/s (mean ± sd) | Δ throughput | Δ CPU per event | Δ peak RSS | Verdict |"
    echo "|---|---|---|---|---|---|---|"
    awk -F, 'NR > 1 {
      k = $1 SUBSEP $2; n[k]++; s[k] += $6; ss[k] += $6 * $6;
      cpe[k] += ($7 > 0 ? $7 / $4 : 0); rss[k] += $8; pl[$1] = 1
    }
    function mean(k) { return s[k] / n[k] }
    function sd(k)   { return n[k] > 1 ? sqrt((ss[k] - s[k] * s[k] / n[k]) / (n[k] - 1)) : 0 }
    END {
      for (p in pl) {
        a = p SUBSEP "stock"; b = p SUBSEP "pgo"
        if (!(a in n) || !(b in n)) continue
        d = (mean(b) / mean(a) - 1) * 100
        noise = (sd(a) / mean(a) + sd(b) / mean(b)) * 100
        dc = (cpe[a] > 0 ? ((cpe[b] / n[b]) / (cpe[a] / n[a]) - 1) * 100 : 0)
        dr = (rss[a] > 0 ? ((rss[b] / n[b]) / (rss[a] / n[a]) - 1) * 100 : 0)
        v = (n[a] < 3 || n[b] < 3) ? "too few runs" : (d > noise ? "faster" : (d < -noise ? "**REGRESSION**" : "within noise"))
        printf "| %s | %.0f ± %.0f | %.0f ± %.0f | %+.1f%% | %+.1f%% | %+.1f%% | %s |\n", p, mean(a), sd(a), mean(b), sd(b), d, dc, dr, v
      }
    }' "$CSV" | sort
    echo
    echo "Verdict: \"faster\" / \"REGRESSION\" only when |Δ throughput| exceeds the sum of both binaries' coefficients of variation; needs ≥ 3 runs."
    echo
    echo "SHA-256: stock $(sha256sum "$BIN/vector-stock" | cut -d' ' -f1), pgo $(sha256sum "$PGO_BIN" | cut -d' ' -f1), profile $(cut -d' ' -f1 "$RESULTS/pgo.profdata.sha256" 2>/dev/null || echo '?')"
  } > "$RESULTS/summary.md"
  cat "$RESULTS/summary.md"
}

# ---------------------------------------------------------------------------

PHASES="setup clone datasets stock validate instrument train pgo bench summary"

marker() {  # where a phase records completion
  case "$1" in
    setup|clone|stock|instrument) echo "$STATE/$1.done" ;;
    datasets) echo "$DATA/.done" ;;
    *) echo "$RUN_STATE/$1.done" ;;
  esac
}

run_phase() {
  local p=$1 m
  m=$(marker "$p")
  if [[ -f $m && $p != summary ]]; then log "skip $p (done)"; return; fi
  "phase_$p"
  mkdir -p "$(dirname "$m")"; touch "$m"
}

main() {
  mkdir -p "$WORKDIR" "$STATE" "$RUN_STATE" "$LOGS" "$RESULTS" "$BIN"
  local cmd=${1:-}
  case "$cmd" in
    all)
      local p
      log "start: pipelines=[$PIPELINES] train=[$TRAIN_PIPELINES] bench_lines=$BENCH_LINES train_lines=$TRAIN_LINES runs=$RUNS pin=${PIN_CPUS:-none}"
      for p in $PHASES; do run_phase "$p"; done
      log "ALL DONE: $RESULTS/summary.md"
      ;;
    smoke)
      RUN_NAME=smoke BENCH_LINES=${SMOKE_BENCH_LINES:-200000} TRAIN_LINES=${SMOKE_TRAIN_LINES:-50000} RUNS=${SMOKE_RUNS:-3} \
        exec "$0" all
      ;;
    status)
      echo "workdir: $WORKDIR  run: $RUN_NAME"
      echo "shared: $(ls "$STATE" 2>/dev/null | tr '\n' ' ')"
      echo "run:    $(ls "$RUN_STATE" 2>/dev/null | tr '\n' ' ')"
      [[ -f $CSV ]] && echo "bench rows: $(( $(wc -l < "$CSV") - 1 )) of $(( $(echo $PIPELINES | wc -w) * RUNS * 2 ))"
      tail -5 "$LOGS/harness.log" 2>/dev/null || true
      ;;
    setup|clone|datasets|stock|validate|instrument|train|pgo|bench|summary)
      "phase_$cmd"; m=$(marker "$cmd"); mkdir -p "$(dirname "$m")"; touch "$m"
      ;;
    *)
      sed -n '2,31p' "$0"; exit 1
      ;;
  esac
}

main "$@"
