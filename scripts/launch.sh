#!/usr/bin/env bash
# One launcher, multiple vendors. Pick which fetcher(s) the pod(s) run:
#   scripts/launch.sh            # the whole EODHD pull: eodhd + ohlcv (two pods), as one command
#   scripts/launch.sh eodhd      # EODHD minus prices -> src/fetch.py + config/tickers.json -> data/
#                                # (dividends, splits, fundamentals, estimates, news, calendars...)
#   scripts/launch.sh ohlcv      # daily PRICES -> src/fetch_ohlcv.py + config/ohlcv.json -> data/ohlcv,
#                                # data/market, data/eod_bulk (EODHD today; split out 2026-09-29 so
#                                # prices can change vendor/plan/token alone — EODHD_OHLCV_API_TOKEN)
#   scripts/launch.sh nasdaq     # Sharadar/Nasdaq Data Link -> src/fetch_nasdaq.py + config/sharadar.json
#   scripts/launch.sh tiingo     # Tiingo (tertiary cross-check) -> src/fetch_tiingo.py + config/tiingo.json
#   scripts/launch.sh borrow     # D-10 borrow fees (iBorrowDesk) -> src/fetch_borrow.py + config/borrow.json
#   scripts/launch.sh calendar   # D-11 NYSE sessions (source of truth) -> src/fetch_calendar.py
#   scripts/launch.sh finbert    # D-16 FinBERT weights at a pinned sha -> src/fetch_finbert.py
#   scripts/launch.sh fomc       # FOMC meeting dates + statement times from federalreserve.gov
#                                # -> src/fetch_fomc.py + config/fomc.json -> data_fomc/fomc.json (free, no key)
#   scripts/launch.sh intraday   # 1-minute bars incl. extended hours for every stock we hold
#                                # -> src/fetch_intraday.py + config/intraday.json (+ tickers.json,
#                                # watchlist_eodhd.json for the universe) -> data/tickdata/ (Parquet,
#                                # append-only; the pod grows the volume 1 GB at a time when low)
#   scripts/launch.sh post       # WAITS for today's vendor manifests, then validate -> build_m1.
#                                # Fire it alongside `all`; it self-sequences. This is the stage
#                                # that keeps the M1 tables in step with the data.
#   scripts/launch.sh m1         # §3/§4 landing layer -> src/build_m1.py (Parquet + qlib bridge)
#                                # Needs pandas+pyarrow, installed via PIP_PACKAGES. Run AFTER
#                                # validate, since it consumes quarantine.json — launch.sh returns
#                                # once the pod is up, so to launch both back to back use
#                                # `M1_WAIT_FOR_VALIDATE=1 scripts/launch.sh m1` (it waits in-pod).
#   scripts/launch.sh validate   # D-12/M1-04 cross-vendor check + Q-004 + repair -> src/validate.py
#                                # NOT part of `all`: it must run AFTER the eodhd + ohlcv passes, and
#                                # `all` launches pods in parallel. Reads the volume only — no API calls,
#                                # no credits. Idempotent, so re-running is always safe.
#   scripts/launch.sh all        # the DAILY ROUTINE: eodhd + ohlcv + nasdaq + tiingo + borrow + calendar
#                                # + finbert + intraday + fomc.
#                                # Tiingo's skip_fresh_days makes its warm runs near-free (fresh files
#                                # skipped, budget overruns defer), so daily inclusion costs ~nothing.
#                                # borrow needs no key and finishes in seconds, but it is the one job
#                                # whose MISSED DAYS ARE UNRECOVERABLE (spec G-05) — never drop it.
#
# For each requested vendor it (1) uploads that fetcher + its config to the network volume (code/),
# then (2) creates a CPU pod (pinned to the volume's datacenter) that runs the fetcher and
# self-terminates. The vendors share the volume without colliding (distinct data namespaces).
# Fire-and-forget: prints the pod id(s) and exits. download/clear/storage_usage/killpod are shared.
#
# WATCHLIST: eodhd, ohlcv, nasdaq, tiingo and borrow also upload config/watchlist_<vendor>.json, and
# their pod runs the same fetcher on it first, into <data tree>/watchlist/ — data-only names that M1
# and the models never read (see src/bootstrap.sh). WATCHLIST_ONLY=1 skips the main pass:
#   WATCHLIST_ONLY=1 scripts/launch.sh          # backfill/refresh just the EODHD watchlist (both halves)
#
# DRY_RUN=1 prints what would be uploaded/launched without touching S3 or creating pods.
. "$(dirname "$0")/_common.sh"

# Bare `launch.sh` has always meant "the EODHD pull", so since the split it launches BOTH halves —
# a bare relaunch after an EODHD outage must not quietly skip the prices.
case "${1:-}" in
  all)            VENDORS="eodhd ohlcv nasdaq tiingo borrow calendar finbert intraday fomc" ;;
  "")             VENDORS="eodhd ohlcv" ;;
  eodhd)          VENDORS="eodhd" ;;
  ohlcv|prices)   VENDORS="ohlcv" ;;
  nasdaq|sharadar) VENDORS="nasdaq" ;;
  tiingo)         VENDORS="tiingo" ;;
  borrow|ibkr)    VENDORS="borrow" ;;
  calendar)       VENDORS="calendar" ;;
  finbert)        VENDORS="finbert" ;;
  fomc|fed)       VENDORS="fomc" ;;
  intraday|minute|tickdata) VENDORS="intraday" ;;
  m1|landing)     VENDORS="m1" ;;
  post)           VENDORS="post" ;;
  validate|qa)    VENDORS="validate" ;;
  *)
    echo "unknown vendor '$1' (valid: eodhd, ohlcv, nasdaq, tiingo, borrow, calendar, finbert, intraday, fomc, validate, m1, post, all; none = eodhd + ohlcv)" >&2; exit 2 ;;
esac
: "${RUNPOD_API_KEY:?account rpa_ key, set in runpod/.env}"

DC="${RUNPOD_DATACENTER:-EU-RO-1}"
IMAGE="${RUNPOD_IMAGE:-python:3.11-slim}"
STORE_LOGS="${STORE_LOGS:-false}"     # when true, the fetcher stores a run log on success (errors always log)
DRY_RUN="${DRY_RUN:-}"

# RunPod REST API. v1 (rest.runpod.io/v1) was retired 2026-11-15 and its hostname stopped
# resolving, so every create failed "Could not resolve host" and the nightly went red
# (2026-11-30 onward). v2 is the same Bearer key on a different host, with a different body.
RUNPOD_API="https://api.runpod.io/v2"

# CPU flavors to try, in order. v1 took a list and rented whichever was free; v2's `cpu.id`
# is ONE flavor and the API does not search for capacity, so attempt_create walks this list.
# Valid: cpu3c cpu3g cpu3m cpu5c cpu5g cpu5m. RUNPOD_CPU_FLAVORS may be the old JSON-array
# form (["cpu3c","cpu5c"]) or space/comma separated; both are reduced to a word list here.
FLAVORS="${RUNPOD_CPU_FLAVORS:-cpu3c cpu3g cpu3m cpu5c cpu5g cpu5m}"
FLAVORS="$(printf '%s' "$FLAVORS" | tr -d '[]"' | tr ',' ' ')"

# Container disk is host-local scratch, NOT the network volume: every fetcher writes its
# data to /workspace (the volume), so this only has to hold the image + pip deps (~1-2 GB).
# It is also a REAL placement constraint — on 2026-08-27 EU-RO-1 refused a 20 GB request at
# every vCPU count and flavor while an otherwise identical 10 GB request placed instantly.
# Keep this small; raise it per-run with RUNPOD_CONTAINER_DISK_GB if a job ever needs it.
CONTAINER_DISK="${RUNPOD_CONTAINER_DISK_GB:-10}"

# GPU FALLBACK. EU-RO-1 runs out of CPU capacity for hours at a time (2026-08-24, -26, -27),
# and the volume pins us to that one datacenter, so "wait for CPU" can mean missing the open.
# GPU hosts are a separate pool and are frequently free when every CPU flavor is refused, so
# every CPU job falls back to the CHEAPEST placeable GPU. This is a capacity workaround, not
# a compute change: the jobs are pure-Python/pandas and never touch CUDA.
#
# The economics favour it. Measured in EU-RO-1 on 2026-08-27, 1 GPU with the volume attached:
#   RTX A4500      $0.25/hr  12 vCPU  62 GB RAM
#   RTX 4000 Ada   $0.28/hr   9 vCPU  50 GB RAM
#   RTX 4090       $0.74/hr  16 vCPU  61 GB RAM
# A GPU pod carries FAR more RAM than any CPU flavor (4-16 GB), so the fallback also makes the
# 8 GB memory floor moot. Jobs run minutes, so the delta is cents. Cheapest first; A4500 is
# ~5x the RAM of the 4-vCPU CPU pod for a few cents an hour more.
# Set GPU_FALLBACK=0 to disable, or RUNPOD_GPU_FALLBACK_TYPES to reorder.
GPU_FALLBACK="${GPU_FALLBACK:-1}"
GPU_FALLBACK_TYPES="${RUNPOD_GPU_FALLBACK_TYPES:-NVIDIA RTX A4500|NVIDIA RTX 4000 Ada Generation|NVIDIA GeForce RTX 3090|NVIDIA RTX A6000|NVIDIA GeForce RTX 4090|NVIDIA A40}"

FAILED=""

# One pod per vendor at a time: a vendor whose pod is still running (e.g. tiingo's ~5h paced run)
# is skipped, not doubled — makes a daily `all` idempotent. Fail-open: if the list call errors,
# RUNNING_PODS is empty and launches proceed.
RUNNING_PODS=$(curl -sS --max-time 30 "$RUNPOD_API/pods" \
  -H "Authorization: Bearer ${RUNPOD_API_KEY}" 2>/dev/null) || RUNNING_PODS=""

launch_vendor() {
  local VENDOR="$1" FETCH_SCRIPT CONFIG_FILE TOKEN_VAR TOKEN_VAL DATA_SUBDIR VCPU WATCH_FILE="" EXTRA_PIP="" EXTRA_ENV=""
  local EXTRA_CONFIGS="" EXTRA_SRC="" JOB_ENV=""
  # RunPod gives 2 GB per vCPU. Default 2 vCPU / 4 GB is fine for the genuinely streaming fetchers
  # (eodhd, ohlcv, tiingo, borrow, calendar, finbert, fomc, intraday); the two that hold whole frames in
  # memory get more below. Override globally with RUNPOD_VCPU. Every OOM this repo has taken was on
  # a job left at a default that used to fit, so raise the default rather than remember a flag.
  VCPU="${RUNPOD_VCPU:-2}"
  case "$VENDOR" in
    # nasdaq: _stream_bulk_zip made the whole-market BULK pull constant-memory (~99 MB peak), which
    # is why this dropped to 2 vCPU. But the nightly INCREMENTAL path is a different shape — it
    # merges each 30-ticker batch's history in memory — and it has now OOM-killed a 4 GB pod twice
    # (2026-09-17 and 2026-09-22, both `fetch=137` partway through `stocks incr batch N/18`). The
    # window is the same 18 batches that SUCCEEDED on 2026-09-20, so 4 GB is not "enough with
    # headroom", it is right at the edge and drifting over as history accumulates. 4 vCPU / 8 GB.
    nasdaq)              VCPU="${RUNPOD_VCPU:-4}" ;;
    # eodhd: its per-ticker pass runs on 8 threads since 2026-09-29, and a news merge holds the whole
    # stored file in RAM at ~3x its size (NVDA's is 560 MB). Sequentially that fit in 4 GB; in
    # parallel it did not — the first threaded run was OOM-killed on 2026-09-30 (fetch=137) inside
    # NVDA's merge, after AAPL/AMZN/GOOG/GOOGL/MSFT had already been merged. merge_budget_mb bounds
    # the files merged AT ONCE, not what the allocator keeps from earlier ones. 4 vCPU / 8 GB.
    eodhd)               VCPU="${RUNPOD_VCPU:-4}" ;;
    # m1/post/validate hold whole tables in pandas, which streaming does not help. 8 GB was the
    # default until 2026-09-17, when build_m1 was SIGKILLed (exit=-9) at 8 GB right after
    # fundamentals_pit (5.2M rows over a 517-ticker universe) and only an 8-vCPU rerun finished it.
    # 8 vCPU / 16 GB buys the whole OOM class for cents on a job that runs ~7 min.
    m1|post|validate)    VCPU="${RUNPOD_VCPU:-8}" ;;
  esac
  # MEMORY FLOOR. RunPod gives 2 GB per vCPU, and on 2026-08-27 a 2-vCPU (4 GB) post pod had
  # BOTH stages SIGKILLed (exit -9) partway through: validate died before writing quarantine.json
  # and build_m1 died after 6 of 8 tables. The pod still terminated normally, so m1/_manifest.json
  # silently stayed a day stale with a half-rewritten table set — models then read yesterday's
  # tables believing them current. Refuse rather than half-build; ALLOW_SMALL_POD=1 to override
  # (e.g. deliberately taking the only slot available to hold post.py's manifest gate).
  case "$VENDOR" in
    m1|post|validate)
      if [ "$VCPU" -lt 4 ] && [ -z "${ALLOW_SMALL_POD:-}" ]; then
        echo "REFUSING $VENDOR at ${VCPU} vCPU ($((VCPU * 2)) GB): needs >= 4 vCPU / 8 GB." >&2
        echo "  4 GB SIGKILLs these stages partway and leaves a STALE m1 manifest behind." >&2
        echo "  Set ALLOW_SMALL_POD=1 to override if you accept a possible half-build." >&2
        return 1
      fi ;;
  esac
  case "$VENDOR" in
    eodhd)
      # Everything we need from EODHD except prices (those are `ohlcv`, below). Manifest data/_run.json.
      # Tickers run on the config's `workers` threads; EODHD_WORKERS overrides it for one launch
      # (EODHD_WORKERS=1 = the old sequential pass).
      FETCH_SCRIPT="fetch.py";        CONFIG_FILE="tickers.json";  DATA_SUBDIR="data"
      WATCH_FILE="watchlist_eodhd.json"
      JOB_ENV="\"WORKERS\": \"${EODHD_WORKERS:-}\","
      TOKEN_VAR="EODHD_API_TOKEN";    TOKEN_VAL="${EODHD_API_TOKEN:-}" ;;
    ohlcv)
      # Daily PRICES, split out of the EODHD pull 2026-09-29: per-ticker eod -> data/ohlcv/, SPY ->
      # data/market/, the bulk day-files -> data/eod_bulk/ — the same paths as before, so no reader
      # changed. fetch_ohlcv.py runs fetch.py (EXTRA_SRC) with ohlcv.json and its own manifest,
      # data/_run_ohlcv.json, which post waits on. Its universe comes from tickers.json and
      # watchlist_eodhd.json (`stocks_from`), so those ride along. Warm night: ~3 min (517 eod calls
      # at ~2.5 s on 8 workers; EODHD_WORKERS overrides), then up to 80 min waiting for EODHD to
      # finish filling the newest day-file (see config/ohlcv.json).
      # EODHD_OHLCV_API_TOKEN, when set, runs prices on a different EODHD key from the eodhd job.
      FETCH_SCRIPT="fetch_ohlcv.py";  CONFIG_FILE="ohlcv.json";    DATA_SUBDIR="data"
      WATCH_FILE="watchlist_ohlcv.json"
      EXTRA_SRC="fetch.py"
      EXTRA_CONFIGS="tickers.json watchlist_eodhd.json"
      JOB_ENV="\"WORKERS\": \"${EODHD_WORKERS:-}\","
      TOKEN_VAR="EODHD_API_TOKEN";    TOKEN_VAL="${EODHD_OHLCV_API_TOKEN:-${EODHD_API_TOKEN:-}}" ;;
    nasdaq)
      FETCH_SCRIPT="fetch_nasdaq.py"; CONFIG_FILE="sharadar.json"; DATA_SUBDIR="data_nasdaq"
      WATCH_FILE="watchlist_sharadar.json"
      TOKEN_VAR="SHARADAR_API_KEY";   TOKEN_VAL="${SHARADAR_API_KEY:-${NASDAQ_DATA_LINK_API_KEY:-}}" ;;
    tiingo)
      FETCH_SCRIPT="fetch_tiingo.py"; CONFIG_FILE="tiingo.json";   DATA_SUBDIR="data_tiingo"
      WATCH_FILE="watchlist_tiingo.json"
      TOKEN_VAR="TIINGO_API_TOKEN";   TOKEN_VAL="${TIINGO_API_TOKEN:-}" ;;
    borrow)
      # No vendor key: iBorrowDesk's free history needs none, and the retired IBKR short-stock file
      # (config countries: []) was anonymous FTP. TOKEN_VAR is passed through as a
      # harmless empty env var so the payload shape stays identical across vendors.
      FETCH_SCRIPT="fetch_borrow.py"; CONFIG_FILE="borrow.json";   DATA_SUBDIR="data_borrow"
      WATCH_FILE="watchlist_borrow.json"
      # iBorrowDesk v2 all-time backfill (collect_history_v2): its universe is intraday.json's names
      # narrowed to each pass's own history universe, so both files ride along. The key is optional —
      # without it that phase logs a skip and the rest of the job is unchanged. BORROW_V2_ONLY=1 runs
      # ONLY that backfill + its validation (no snapshot, no free pull; manifest _run_history_v2.json).
      EXTRA_CONFIGS="tickers.json intraday.json"
      JOB_ENV="\"IBORROWDESK_API_KEY\": \"${IBORROWDESK_API_KEY:-}\", \"BORROW_V2_ONLY\": \"${BORROW_V2_ONLY:-}\","
      # Free-history pacing/budget overrides, forwarded ONLY when set: fetch_borrow.py int()s them, so
      # an empty value would crash it. For a catch-up pass over the whole universe after missed nights:
      #   IBORROWDESK_MAX_REQUESTS=600 IBORROWDESK_PHASE_BUDGET_SEC=14400 scripts/launch.sh borrow
      for v in IBORROWDESK_MAX_REQUESTS IBORROWDESK_PHASE_BUDGET_SEC IBORROWDESK_PACE_SEC; do
        if [ -n "${!v:-}" ]; then JOB_ENV="${JOB_ENV} \"$v\": \"${!v}\","; fi
      done
      TOKEN_VAR="IBKR_FTP_USER";      TOKEN_VAL="${IBKR_FTP_USER:-shortstock}" ;;
    calendar)
      # The only fetcher with a pip dep: exchange_calendars (D-11 needs FUTURE sessions).
      FETCH_SCRIPT="fetch_calendar.py"; CONFIG_FILE="calendar.json"; DATA_SUBDIR="data_calendar"
      # PINNED: spec D-11 says "pin package version; refresh on upgrade" — exchange_calendars
      # ships holiday-rule corrections in point releases, so an unpinned install can
      # silently change the session list (and therefore Q-001) between two runs.
      TOKEN_VAR="PIP_PACKAGES";       TOKEN_VAL="${PIP_PACKAGES:-exchange_calendars==4.13.2}" ;;
    finbert)
      # One-time weights pull, but idempotent (size+sha checked), so it is safe in the daily set.
      FETCH_SCRIPT="fetch_finbert.py"; CONFIG_FILE="finbert.json"; DATA_SUBDIR="data_finbert"
      TOKEN_VAR="HF_ENDPOINT";        TOKEN_VAL="${HF_ENDPOINT:-https://huggingface.co}" ;;
    fomc)
      # FOMC meeting dates, kinds (scheduled / unscheduled / conference call / cancelled) and the
      # statement release time, scraped from federalreserve.gov's public calendar pages — no key, no
      # credits, ~25 pages a night plus each NEW meeting's statement page (old ones are cached under
      # data_fomc/raw/). Seconds to run; fails the run if any year lacks its eight scheduled meetings.
      # TOKEN_VAR carries the site root so the payload shape matches the other vendors.
      FETCH_SCRIPT="fetch_fomc.py";   CONFIG_FILE="fomc.json";     DATA_SUBDIR="data_fomc"
      TOKEN_VAR="FOMC_BASE_URL";      TOKEN_VAL="${FOMC_BASE_URL:-https://www.federalreserve.gov}" ;;
    intraday)
      # 1-minute bars with extended hours for every stock we hold, Parquet under data/tickdata. The
      # universe is config/intraday.json's own names plus the stocks of tickers.json and
      # watchlist_eodhd.json, so those ride along (EXTRA_CONFIGS) and an index change flows in with
      # no edit. Needs pyarrow: the payload carries one TOKEN_VAR and here that must be the EODHD
      # token, so pip goes through EXTRA_PIP -> a second "PIP_PACKAGES" env line. Append-only:
      # existing bars are never rewritten. A warm night is ~2.6k credits and minutes; a cold symbol
      # ~70 requests, so a new batch backfills over a night or two (budget-capped, resumes). The pod
      # grows the network volume 1 GB at a time when free space drops under min_free_gb (it has the
      # key and NETWORK_VOLUME_ID); exit 75 only when it cannot. INTRADAY_RESERVE_CREDITS /
      # INTRADAY_MAX_RUN_MINUTES / INTRADAY_WORKERS override the config for one launch.
      FETCH_SCRIPT="fetch_intraday.py"; CONFIG_FILE="intraday.json"; DATA_SUBDIR="data/tickdata"
      EXTRA_CONFIGS="tickers.json watchlist_eodhd.json"
      JOB_ENV="\"RESERVE_CREDITS\": \"${INTRADAY_RESERVE_CREDITS:-}\", \"MAX_RUN_MINUTES\": \"${INTRADAY_MAX_RUN_MINUTES:-}\", \"WORKERS\": \"${INTRADAY_WORKERS:-}\","
      TOKEN_VAR="EODHD_API_TOKEN";    TOKEN_VAL="${EODHD_API_TOKEN:-}"; EXTRA_PIP="${INTRADAY_PIP:-pyarrow tzdata}" ;;
    post)
      # Waits for the fetchers, then runs validate + build_m1 in one pod. Same pip deps as m1,
      # and the same 8 GB — it ends up doing the M1 build itself. It shells out to both stages.
      FETCH_SCRIPT="post.py";         CONFIG_FILE="calendar.json"; DATA_SUBDIR="m1"
      EXTRA_SRC="validate.py build_m1.py"
      TOKEN_VAR="PIP_PACKAGES";       TOKEN_VAL="${PIP_PACKAGES:-pandas pyarrow}" ;;
    m1)
      # The landing layer is the one job with heavy pip deps; it reads every vendor tree off the
      # volume and writes the M1 Parquet tables + qlib CSVs back to it.
      # M1_WAIT_FOR_VALIDATE=1: the pod first waits for a validate launched alongside it to finish
      # (build_m1.py's wait_for_validate), so `launch.sh validate; launch.sh m1` cannot race.
      FETCH_SCRIPT="build_m1.py";     CONFIG_FILE="calendar.json"; DATA_SUBDIR="m1"
      JOB_ENV="\"WAIT_FOR_VALIDATE\": \"${M1_WAIT_FOR_VALIDATE:-}\","
      TOKEN_VAR="PIP_PACKAGES";       TOKEN_VAL="${PIP_PACKAGES:-pandas pyarrow}" ;;
    validate)
      # Consumes the other vendors' output; no config file of its own and no credential.
      FETCH_SCRIPT="validate.py";     CONFIG_FILE="calendar.json"; DATA_SUBDIR="data_quality"
      TOKEN_VAR="VALIDATE_ARGS";      TOKEN_VAL="${VALIDATE_ARGS:---repair}" ;;
  esac
  if [ -z "$TOKEN_VAL" ]; then
    echo "SKIP $VENDOR: $TOKEN_VAR not set in runpod/.env" >&2
    return 1
  fi
  if printf '%s' "$RUNNING_PODS" | grep -q "investopediaclaude-${VENDOR}"; then
    echo "SKIP $VENDOR: pod investopediaclaude-${VENDOR} is already running (its run is in progress)"
    return 0
  fi

  if [ -n "$WATCH_FILE" ] && [ ! -f "$ROOT/config/$WATCH_FILE" ]; then
    WATCH_FILE=""      # no watchlist config for this vendor -> the pod runs its main pass only
  fi

  if [ -n "$DRY_RUN" ]; then
    echo "DRY_RUN: would upload src/$FETCH_SCRIPT${EXTRA_SRC:+ + $EXTRA_SRC} + src/bootstrap.sh + config/$CONFIG_FILE${WATCH_FILE:+ + config/$WATCH_FILE}${EXTRA_CONFIGS:+ + $EXTRA_CONFIGS} to $BUCKET/code/"
    echo "DRY_RUN: would create CPU pod investopediaclaude-${VENDOR} in ${DC} (FETCH_SCRIPT=$FETCH_SCRIPT, token=$TOKEN_VAR${EXTRA_PIP:+, PIP_PACKAGES=$EXTRA_PIP}${WATCH_FILE:+, WATCH_CONFIG=$WATCH_FILE}${WATCHLIST_ONLY:+, WATCHLIST_ONLY=1}, DATA_DIR=/workspace/$DATA_SUBDIR)"
    return 0
  fi

  echo "Uploading $VENDOR code to $BUCKET/code/ ..."
  aws s3 cp $S3FLAGS "$ROOT/src/$FETCH_SCRIPT"      "$BUCKET/code/$FETCH_SCRIPT"
  for EXTRA in $EXTRA_SRC; do          # code the entry script runs: post -> its two stages, ohlcv -> fetch.py
    aws s3 cp $S3FLAGS "$ROOT/src/$EXTRA"           "$BUCKET/code/$EXTRA"
  done
  aws s3 cp $S3FLAGS "$ROOT/src/bootstrap.sh"       "$BUCKET/code/bootstrap.sh"
  aws s3 cp $S3FLAGS "$ROOT/config/$CONFIG_FILE"    "$BUCKET/code/$CONFIG_FILE"
  if [ -n "$WATCH_FILE" ]; then
    aws s3 cp $S3FLAGS "$ROOT/config/$WATCH_FILE"   "$BUCKET/code/$WATCH_FILE"
  fi
  for EXTRA_CONFIG in $EXTRA_CONFIGS; do
    aws s3 cp $S3FLAGS "$ROOT/config/$EXTRA_CONFIG" "$BUCKET/code/$EXTRA_CONFIG"
  done

  # post.py's manifest gate: "fresh" = ended_at newer than this launch (see post.py docstring)
  local PAYLOAD RESP CODE BODY POD_ID LAUNCHED_AT
  LAUNCHED_AT=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
  # EXTRA_ENV: an optional second env line (only intraday uses it), so PIP_PACKAGES can ride
  # alongside a vendor token without duplicating a JSON key for the vendors whose TOKEN_VAR IS
  # PIP_PACKAGES. An empty line inside the object is valid JSON.
  if [ -n "$EXTRA_PIP" ] && [ "$TOKEN_VAR" != "PIP_PACKAGES" ]; then
    EXTRA_ENV="\"PIP_PACKAGES\": \"${EXTRA_PIP}\","
  fi
  EXTRA_ENV="${EXTRA_ENV} ${JOB_ENV}"
  # COMPUTE is the only part that differs between a CPU pod and the GPU fallback.
  # REST v2 body: exactly one of `cpu`/`gpu`; the volume goes in mounts.network; v1's
  # dockerStartCmd is `cmd` (python:3.11-slim has no ENTRYPOINT, so it is the whole command).
  # v2 rejects unknown fields with 422, so nothing v1-only may ride along here.
  build_payload() {   # $1: "cpu" or "gpu"  $2: CPU flavor id or GPU type id
    local COMPUTE
    if [ "$1" = "cpu" ]; then
      COMPUTE="\"cpu\": {\"id\": \"$2\", \"vcpuCount\": ${VCPU}}"
    else
      COMPUTE="\"gpu\": {\"id\": \"$2\", \"count\": 1}"
    fi
    cat <<JSON
{
  "name": "investopediaclaude-${VENDOR}",
  ${COMPUTE},
  "cloud": "SECURE",
  "image": "${IMAGE}",
  "mounts": {"network": [{"volumeId": "${RUNPOD_VOLUME_ID}", "path": "/workspace"}]},
  "disk": ${CONTAINER_DISK},
  "dataCenterIds": ["${DC}"],
  "cmd": ["bash", "/workspace/code/bootstrap.sh"],
  "env": {
    "${TOKEN_VAR}": "${TOKEN_VAL}",
    ${EXTRA_ENV}
    "TIINGO_API_TOKEN2": "${TIINGO_API_TOKEN2:-}",
    "TIINGO_API_TOKEN3": "${TIINGO_API_TOKEN3:-}",
    "FETCH_SCRIPT": "${FETCH_SCRIPT}",
    "CONFIG_PATH": "/workspace/code/${CONFIG_FILE}",
    "WATCH_CONFIG": "${WATCH_FILE}",
    "WATCHLIST_ONLY": "${WATCHLIST_ONLY:-}",
    "DATA_DIR": "/workspace/${DATA_SUBDIR}",
    "RUNPOD_TERMINATE_KEY": "${RUNPOD_API_KEY}",
    "NETWORK_VOLUME_ID": "${RUNPOD_VOLUME_ID}",
    "STORE_LOGS": "${STORE_LOGS}",
    "POST_LAUNCHED_AT": "${LAUNCHED_AT}"
  }
}
JSON
  }

  # Try each CPU flavor first (cheapest); on a capacity refusal walk the GPU list cheapest-first.
  # v2 status codes (POST /v2/pods docs): 201 placed; 400 = "this combination could not be
  # placed" (try the next candidate); 422 = body breaks the contract (never retry); 401/403/409
  # = key, permission or account-limit problems that no other flavor or GPU will fix.
  local KIND
  attempt_create() {   # $1: "cpu"|"gpu"  $2: flavor id or GPU type id
    PAYLOAD=$(build_payload "$1" "$2")
    RESP=$(curl -sS -w $'\n%{http_code}' -X POST "$RUNPOD_API/pods" \
      -H "Authorization: Bearer ${RUNPOD_API_KEY}" \
      -H 'Content-Type: application/json' \
      -d "$PAYLOAD")
    CODE=$(printf '%s' "$RESP" | tail -n1)
    BODY=$(printf '%s' "$RESP" | sed '$d')
    [ "$CODE" = "201" ] || [ "$CODE" = "200" ]
  }

  echo "Creating $VENDOR CPU pod in ${DC} ..."
  local F PLACED=""
  for F in $FLAVORS; do
    if attempt_create cpu "$F"; then KIND="CPU $F ${VCPU}vCPU"; PLACED=1; break; fi
    [ "$CODE" = "400" ] || break      # not a capacity refusal: stop and report it
    echo "  $F: not placeable in ${DC} (HTTP 400)" >&2
  done
  # Only a capacity shortage justifies paying for a GPU; a malformed request or a bad
  # token must still fail loudly rather than silently retrying six more times.
  if [ -z "$PLACED" ] && [ "$GPU_FALLBACK" = "1" ] && [ "$CODE" = "400" ]; then
    echo "  no CPU capacity in ${DC} — falling back to the cheapest available GPU" >&2
    local OLDIFS="$IFS" G
    IFS='|'
    for G in $GPU_FALLBACK_TYPES; do
      IFS="$OLDIFS"
      [ -n "$G" ] || continue
      echo "  trying GPU: $G" >&2
      if attempt_create gpu "$G"; then KIND="GPU $G"; PLACED=1; break; fi
      [ "$CODE" = "400" ] || break
      IFS='|'
    done
    IFS="$OLDIFS"
  fi

  if [ -z "$PLACED" ]; then
    echo "$VENDOR pod create failed (HTTP $CODE):" >&2
    echo "$BODY" >&2
    case "$CODE" in
      000) echo "Never reached $RUNPOD_API (DNS/network) — nothing was tried on RunPod's side." >&2 ;;
      422) echo "RunPod rejected the request body (contract violation; see 'errors' above)." >&2 ;;
      400) echo "Hint: if it complains about CPU flavor, set RUNPOD_CPU_FLAVORS in runpod/.env" >&2
           echo "(valid flavors: cpu3c cpu3g cpu3m cpu5c cpu5g cpu5m)" >&2
           [ "$GPU_FALLBACK" = "1" ] && echo "GPU fallback also found nothing free in ${DC}." >&2 ;;
    esac
    return 1
  fi
  echo "  placed on: $KIND"

  if command -v jq >/dev/null; then
    POD_ID=$(printf '%s' "$BODY" | jq -r '.id // empty')
  else
    # NOT the old greedy sed: `.*"id"` matches the LAST "id" in the body, so a nested
    # networkVolume.id wins and you get the volume id instead of the pod id (see
    # launch_predict.sh, which shipped that bug and mis-reported a pod on 2026-08-27).
    POD_ID=$(printf '%s' "$BODY" | \
      python3 -c 'import json,sys; print(json.load(sys.stdin).get("id",""))' 2>/dev/null)
  fi

  if [ -n "${POD_ID:-}" ]; then
    printf '%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$VENDOR" "$POD_ID" >> "$ROOT/runpod/launched-pods.log"
  fi
  echo "Launched $VENDOR pod ${POD_ID:-?} — it will fetch data to ${BUCKET}/ and self-terminate."

  # STARTUP VERIFICATION. `status: RUNNING` is NOT proof the job started: RunPod can place a
  # pod on a bad machine where the container never launches, and it then sits allocated and BILLING
  # with no public IP and no output. Observed repeatedly, once for 70 minutes. The only reliable
  # signal is bootstrap.sh's own log appearing on the volume, so poll for that and relaunch if it
  # never shows — the replacement usually lands on a different machine.
  [ -n "${POD_ID:-}" ] || return 0
  local i=0
  while [ $i -lt "${STARTUP_CHECKS:-12}" ]; do
    sleep "${STARTUP_POLL_SEC:-15}"
    i=$((i + 1))
    if aws s3 ls $S3FLAGS "$BUCKET/_pod_logs/" 2>/dev/null | grep -q -- "-${POD_ID}.log"; then
      echo "  $VENDOR pod $POD_ID confirmed started (bootstrap log on volume)"
      return 0
    fi
  done
  echo "  !! $VENDOR pod $POD_ID produced no bootstrap log in $((i * ${STARTUP_POLL_SEC:-15}))s" >&2
  echo "     (dead RunPod machine — killing it so it stops billing, and retrying once)" >&2
  curl -sS -X DELETE "$RUNPOD_API/pods/$POD_ID" \
    -H "Authorization: Bearer ${RUNPOD_API_KEY}" -o /dev/null 2>/dev/null || true
  return 42   # caller relaunches
}

# _common.sh sets -e; each leg runs under `if` so one vendor's failure still launches the rest,
# and the script exits nonzero listing what failed.
for V in $VENDORS; do
  # `set -e` (from _common.sh) would abort the script on a non-zero return before rc could be
  # read, so capture it in a condition context.
  rc=0; launch_vendor "$V" || rc=$?
  if [ "$rc" = "42" ]; then          # accepted but never started — one retry
    rc=0; launch_vendor "$V" || rc=$?
    [ "$rc" = "42" ] && rc=1
  fi
  [ "$rc" != "0" ] && FAILED="$FAILED $V"
done

# `all` on its own fetches but never BUILDS. post has to be fired alongside it, not after it:
# post gates on vendor manifests newer than its OWN launch, so a post started once the fetchers
# have finished waits out its full 240-min timeout and then builds with recorded gaps. An `all`
# with no post therefore looks like a clean run and silently leaves m1 a day stale — which is
# exactly what happened on 2026-09-22. Say so rather than let the run look complete.
if [ "${1:-eodhd}" = "all" ] && [ -z "$DRY_RUN" ] && [ -z "${NO_POST_HINT:-}" ]; then
  if ! printf '%s' "$RUNNING_PODS" | grep -q "investopediaclaude-post"; then
    echo ""
    echo "!! NOTE: nothing will BUILD M1 from this fetch — no post pod is running." >&2
    echo "   Fire it now (it self-sequences on tonight's manifests):  scripts/launch.sh post" >&2
    echo "   Or use the one-command form next time, which also reaps, retries an OOM-killed" >&2
    echo "   vendor and verifies the trees:  scripts/daily.sh" >&2
  fi
fi

if [ -n "$FAILED" ]; then
  echo "FAILED to launch:$FAILED" >&2
  exit 1
fi
[ -n "$DRY_RUN" ] && exit 0
echo "Check data later with: scripts/download.sh   (if a pod outlives its job: scripts/reap_pods.sh)"
