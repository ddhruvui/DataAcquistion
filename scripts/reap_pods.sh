#!/usr/bin/env bash
# HOST-SIDE POD REAPER. Kills pods whose job has FINISHED, from this machine, so a run
# never depends on a pod being able to kill itself.
#
# Why this exists: on 2026-09-09 every pod stopped being able to delete itself. The cause
# turned out to be a User-Agent block (Cloudflare 1010 on `Python-urllib/*`, fixed in the
# bootstraps), but the failure mode it exposed is permanent: when self-termination breaks
# for ANY reason, nothing else notices, and the pod:
#   1. bills forever, and
#   2. RESTARTS — RunPod relaunches dockerStartCmd when it exits, so the fetcher RE-RUNS
#      every ~5 min, re-spending vendor API credits (calendar/finbert each ran 5x on
#      2026-09-09 before they were killed by hand), and
#   3. blocks the NEXT night's run: launch.sh SKIPS a vendor whose pod is already up, so
#      that vendor silently never refreshes.
# A pod cannot be trusted to clean up after itself, so this does it from the host instead.
#
# This is NOT killpod.sh. killpod.sh deletes every investopediaclaude-* pod, including
# ones still working, so it is unsafe mid-run. This reaper deletes a pod only after it
# has read that pod's OWN log off the volume and seen the job finish:
#
#   fetchers (eodhd ohlcv nasdaq tiingo borrow calendar finbert intraday fomc)
#       reaped on `fetch=<rc> (…) — terminating pod <id>`, whatever <rc> is: the work is
#       over either way, the log is already on the volume, and these jobs are resumable.
#       A non-zero rc is reported loudly.
#   post / m1 / validate / predict-* / sync   (GATED)
#       reaped only when the exit code is present AND ZERO. These write the M1 tables and
#       the book; a failed one is left alive and reported so it can be looked at, and
#       --reap-failed (or REAP_FAILED=1) reaps those too. Note the trade-off: a stray
#       failed pod also BLOCKS its own relaunch, because launch_predict.sh skips a job
#       whose pod name is already running — so prefer --reap-failed in automation.
#   KEEP_POD=1 pods are never reaped, ever (that flag means "I am inspecting this").
#   A pod with no log on this volume is never reaped (it may be a JOB=exp pod on the
#   experiment volume — point this script at that one with RUNPOD_VOLUME_ID_OVERRIDE).
#
# Usage:
#   scripts/reap_pods.sh                     # one pass: report every pod, reap the finished ones
#   scripts/reap_pods.sh --watch             # keep polling (default: until --deadline, 9h)
#   scripts/reap_pods.sh --watch --until-empty   # …and stop once no pods are left
#   scripts/reap_pods.sh --dry-run           # report only, delete nothing
#   scripts/reap_pods.sh --reap-failed       # also reap gated jobs that exited non-zero
#   scripts/reap_pods.sh --watch --relaunch  # …and RETRY a job the OOM-killer took, on a bigger pod
#   scripts/reap_pods.sh eodhd post          # restrict to these pods (name fragment or id)
#   scripts/reap_pods.sh --force 3tkh6tp97rh5x4  # delete these ids without reading a log
#   RUNPOD_VOLUME_ID_OVERRIDE=<vol-id> scripts/reap_pods.sh  # pods on another volume (JOB=exp)
#
# SELF-CORRECTION (--relaunch / REAP_RELAUNCH=1). One failure class here is fixable without a
# human: a pod killed for MEMORY. Its log ends in `fetch=137` (the container OOM-killer) or
# `fetch=-9` (python reporting the SIGKILL), the job is deterministic, and the identical work
# succeeds on a bigger pod — nasdaq has died this way twice (2026-09-17, 2026-09-22) and build_m1
# once. With --relaunch the reaper deletes the corpse and relaunches that vendor at
# REAP_RETRY_VCPU, ONCE. Nothing else is retried on purpose: a vendor 4xx, a lapsed plan or an
# empty upstream file repeats identically, so a blind retry only burns credits.
#
# Pods usually delete THEMSELVES seconds after `fetch=`, before any poll sees them, so the retry also
# runs from the logs (retry_gone_ooms): a pod launched from this checkout whose log ends 137/-9 and
# which is gone is retried the same way — once per vendor, and not if that vendor was already
# relaunched since. Before 2026-09-30 only live pods were checked, so this never fired.
#
# post is retried as `validate` then `m1`, never as `post`: a fresh post gates on vendor manifests
# newer than its OWN launch, and by then the fetchers have finished, so that gate could never
# clear — it would idle out its 240-min timeout before building.
#
# Env: REAP_POLL (120s), REAP_DEADLINE (32400s), REAP_TAIL_BYTES (8192), REAP_FAILED,
#      REAP_RELAUNCH, REAP_RETRY_VCPU (8 = 16 GB), REAP_LOOKBACK_MIN (120, see retry_gone_ooms).
# Every deletion is appended to runpod/reaped-pods.log, every retry to runpod/relaunched-pods.log.
. "$(dirname "$0")/_common.sh"
: "${RUNPOD_API_KEY:?account rpa_ key, set in runpod/.env}"

POLL="${REAP_POLL:-120}"
DEADLINE="${REAP_DEADLINE:-32400}"        # 9h: the pod watchdog is 8h, plus slack
TAIL_BYTES="${REAP_TAIL_BYTES:-8192}"
WATCH=""; UNTIL_EMPTY=""; DRY=""; FORCE=""; ONLY=""
REAP_FAILED="${REAP_FAILED:-}"
RELAUNCH="${REAP_RELAUNCH:-}"
RETRY_VCPU="${REAP_RETRY_VCPU:-8}"
RETRIED=""                                # vendors already retried once this process
HANDLED=""                                # pod ids whose outcome has been acted on (either pass)
LIVE_IDS=""                               # pod ids alive in the current pass
LOOKBACK_MIN="${REAP_LOOKBACK_MIN:-120}"

while [ $# -gt 0 ]; do
  case "$1" in
    --watch)        WATCH=1 ;;
    --until-empty)  UNTIL_EMPTY=1 ;;
    --poll)         POLL="$2"; shift ;;
    --deadline)     DEADLINE="$2"; shift ;;
    --dry-run|-n)   DRY=1 ;;
    --reap-failed)  REAP_FAILED=1 ;;
    --relaunch)     RELAUNCH=1 ;;
    --retry-vcpu)   RETRY_VCPU="$2"; shift ;;
    --force)        FORCE=1 ;;
    # print the header block: line 2 through the last line that is still a comment
    -h|--help)      sed -n '2,/^[^#]/p' "$0" | sed '$d' | sed 's/^#\{1,\} \{0,1\}//'; exit 0 ;;
    -*)             echo "unknown flag '$1' (see --help)" >&2; exit 2 ;;
    *)              ONLY="$ONLY $1" ;;
  esac
  shift
done
# --force skips the "has this job finished?" check, so it must never be able to sweep
# everything the way killpod.sh does: it only accepts pods named explicitly.
if [ -n "$FORCE" ] && [ -z "$ONLY" ]; then
  echo "--force needs explicit pod ids/names (it skips the finished-job check)" >&2
  echo "  to sweep everything unconditionally that is what scripts/killpod.sh is for" >&2
  exit 2
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/reappods.XXXXXX")"   # BSD `mktemp -t name` fails on GNU (CI runner)
trap 'rm -rf "$TMP"' EXIT
say() { echo "[$(date -u +%H:%M:%SZ)] reap: $*"; }

# name<TAB>id for every investopediaclaude-* pod. Returns non-zero on an unreadable API
# response so a network blip is a "try again later", never "nothing is running".
list_pods() {
  local J
  J="$(curl -sS --max-time 30 https://api.runpod.io/v2/pods \
        -H "Authorization: Bearer $RUNPOD_API_KEY" 2>/dev/null)" || return 1
  printf '%s' "$J" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(1)
pods = d if isinstance(d, list) else d.get("pods", d.get("data", []))
for p in pods:
    name = str(p.get("name") or "")
    if name.startswith("investopediaclaude-") and p.get("id"):
        print("%s\t%s" % (name, p["id"]))
' || return 1
}

LOGKEYS=""
refresh_logkeys() {
  LOGKEYS="$(aws s3 ls $S3FLAGS "$BUCKET/_pod_logs/" 2>/dev/null | awk '{print $4}')" || LOGKEYS=""
}

# Last TAIL_BYTES of a log. The terminate block is ~2 KB, so this stays tiny even for the
# 260 KB EODHD log we would otherwise re-download on every poll. Falls back to a full copy
# if the volume's S3 gateway ever stops honouring Range.
tail_log() {
  aws s3api get-object $S3FLAGS --bucket "$RUNPOD_VOLUME_ID" --key "_pod_logs/$1" \
      --range "bytes=-${TAIL_BYTES}" "$TMP/tail" >/dev/null 2>&1 \
    || aws s3 cp $S3FLAGS "$BUCKET/_pod_logs/$1" "$TMP/tail" --quiet >/dev/null 2>&1 \
    || return 1
  cat "$TMP/tail"
}

delete_pod() {   # $1 name  $2 id  $3 why
  if [ -n "$DRY" ]; then say "DRY-RUN would reap $1 ($2) — $3"; return 0; fi
  local CODE
  CODE="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 30 -X DELETE \
    "https://api.runpod.io/v2/pods/$2" -H "Authorization: Bearer $RUNPOD_API_KEY" 2>/dev/null)" \
    || CODE="000"
  case "$CODE" in
    204|404)
      say "REAPED $1 ($2) — $3 [HTTP $CODE]"
      printf '%s\t%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$1" "$2" "$3" \
        >> "$ROOT/runpod/reaped-pods.log" 2>/dev/null || true ;;
    *)
      say "!! FAILED to reap $1 ($2): HTTP $CODE — will retry next pass" ;;
  esac
}

# Reads one pod's newest log and decides what to do with it.
#   VERDICT=reap|hold|wait   REASON=<human text>
classify() {
  local name="$1" id="$2" keys nkeys newest k t code restarts="" found=""
  VERDICT="wait"; REASON="no log on this volume yet"; EXITCODE=""

  keys="$(printf '%s\n' "$LOGKEYS" | grep -- "-${id}\.log$" | sort || true)"
  [ -n "$keys" ] || return 0
  nkeys="$(printf '%s\n' "$keys" | grep -c . || true)"
  newest="$(printf '%s\n' "$keys" | tail -1)"
  # >1 log for one pod id means the container already died and RunPod relaunched it. With
  # the restart guards in place that costs only the pod's time, but before them it re-ran
  # the whole fetcher every ~5 min (calendar and finbert each ran 5x on 2026-09-09).
  [ "$nkeys" -gt 1 ] && restarts=" [RESTARTED ${nkeys}x]"

  t="$(tail_log "$newest")" || { REASON="log unreadable ($newest)"; return 0; }
  if printf '%s' "$t" | grep -q 'KEEP_POD=1'; then
    VERDICT="hold"; REASON="KEEP_POD=1 — deliberately kept alive, never reaped"; return 0
  fi

  # Which line ends this kind of job, and does a non-zero code block the reap?
  local pat gated=""
  case "$name" in
    investopediaclaude-predict-*)                              pat='job='; gated=1 ;;
    investopediaclaude-sync)                                   pat='sync done ec='; gated=1 ;;
    investopediaclaude-post|investopediaclaude-m1|investopediaclaude-validate)
                                                               pat='fetch='; gated=1 ;;
    *)                                                         pat='fetch=' ;;
  esac

  # Take the code from the OLDEST log that carries one — that is the run that did the work.
  # After a restart the newest log is only the guard re-reporting, and the touch-only
  # markers in the predict/sync bootstraps report the sentinel 98 rather than the real
  # outcome; reading the newest log would strand a SUCCESSFUL gated job on hold forever.
  for k in $keys; do
    if [ "$k" = "$newest" ]; then t="$t"; else t="$(tail_log "$k")" || continue; fi
    code="$(printf '%s\n' "$t" | sed -nE "s/.*${pat}(-?[0-9]+).*/\1/p" | tail -1)"
    [ -n "$code" ] && { found="$k"; break; }
  done
  if [ -z "$found" ]; then
    VERDICT="wait"; REASON="still running (${newest})${restarts}"
    return 0
  fi

  EXITCODE="$code"
  if [ "$code" = "0" ]; then
    VERDICT="reap"; REASON="exit=0${restarts}"
  elif [ -z "$gated" ]; then
    VERDICT="reap"; REASON="exit=${code} (FAILED — see ${found})${restarts}"
  elif [ -n "$REAP_FAILED" ]; then
    VERDICT="reap"; REASON="exit=${code} FAILED, reaped by --reap-failed (see ${found})${restarts}"
  else
    VERDICT="hold"
    REASON="exit=${code} FAILED — NOT reaped, read ${found} then: scripts/reap_pods.sh --force ${id}${restarts}"
  fi
}

# post exiting 0 is not proof it BUILT anything: a 4 GB pod has had both its stages
# SIGKILLed while the pod still exited cleanly, leaving a day-stale m1 manifest that
# models then read as current. Reaping is still right (the job is over) — but say so.
warn_if_stale_m1() {
  local MDATE TODAY
  TODAY="$(date -u +%Y-%m-%d)"
  MDATE="$(aws s3 ls $S3FLAGS "$BUCKET/m1/_manifest.json" 2>/dev/null | awk '{print $1}')" || MDATE=""
  [ "$MDATE" = "$TODAY" ] && return 0
  say "!! post exited 0 but m1/_manifest.json is dated '${MDATE:-missing}', not $TODAY —"
  say "   the M1 tables may be half-built; re-run: scripts/launch.sh post"
}

# Retry a job the OOM-killer took, on a bigger pod. See the --relaunch block in the header
# for why memory deaths are the only class retried, and why post comes back as validate + m1.
# Called AFTER delete_pod: launch.sh skips a vendor whose pod is still up, so retrying before
# the corpse is gone is a silent no-op. launch.sh blocks up to ~3 min per job confirming the
# bootstrap log appeared, which stalls this poll pass — that is wanted, not a bug: it keeps the
# reaper from looping round and launching the same vendor twice.
maybe_relaunch() {   # $1 pod name  $2 exit code
  [ -n "$RELAUNCH" ] || return 0
  local vendor="${1#investopediaclaude-}" jobs j
  case "$2" in 137|-9) ;; *) return 0 ;; esac      # 137 = container OOM-kill, -9 = SIGKILL
  case " $RETRIED " in
    *" $vendor "*)
      say "!! $vendor was OOM-killed AGAIN (exit=$2) after a ${RETRY_VCPU}-vCPU retry — stopping here;"
      say "   read its log, this is no longer just a memory-size problem"
      return 0 ;;
  esac
  case "$vendor" in
    post)             jobs="validate m1" ;;
    predict-*|sync)   return 0 ;;                  # the model repo's jobs, not ours to relaunch
    *)                jobs="$vendor" ;;
  esac
  # After every filter, so a dry run names only the retries a real run would make (it used to say
  # "would retry" for every finished pod, exit 0 included).
  [ -n "$DRY" ] && { say "DRY-RUN would retry [$jobs] (exit=$2) at ${RETRY_VCPU} vCPU"; return 0; }
  RETRIED="$RETRIED $vendor"
  say "$vendor was OOM-killed (exit=$2) — retrying [$jobs] at ${RETRY_VCPU} vCPU ($((RETRY_VCPU * 2)) GB)"
  # post's m1 is launched seconds after its validate, so it must wait in-pod for that validate to
  # finish (M1_WAIT_FOR_VALIDATE). A lone m1 retry must NOT wait: its validate already ran.
  local wait_validate=""
  [ "$jobs" = "validate m1" ] && wait_validate=1
  for j in $jobs; do
    if RUNPOD_VCPU="$RETRY_VCPU" M1_WAIT_FOR_VALIDATE="$wait_validate" \
         "$ROOT/scripts/launch.sh" "$j" >>"$ROOT/runpod/relaunch.log" 2>&1; then
      say "  retried $j at ${RETRY_VCPU} vCPU"
      printf '%s\t%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$vendor" "$j" \
        "oom exit=$2 -> ${RETRY_VCPU}vCPU" >> "$ROOT/runpod/relaunched-pods.log" 2>/dev/null || true
    else
      say "  !! retry of $j FAILED to launch — see $ROOT/runpod/relaunch.log"
      return 0
    fi
  done
}

matches_only() {   # $1 name  $2 id
  [ -z "$ONLY" ] && return 0
  local w
  for w in $ONLY; do
    case "$1" in *"$w"*) return 0 ;; esac
    [ "$2" = "$w" ] && return 0
  done
  return 1
}

# --force: delete exactly what was named, no log read. Used to clear a pod this script
# is deliberately holding, or one whose log never made it to the volume.
if [ -n "$FORCE" ]; then
  PODS="$(list_pods)" || { say "pods API unreadable"; exit 1; }
  n=0
  while IFS=$'\t' read -r NAME ID; do
    [ -n "${ID:-}" ] || continue
    matches_only "$NAME" "$ID" || continue
    delete_pod "$NAME" "$ID" "--force"; n=$((n + 1))
  done <<< "$PODS"
  [ "$n" = "0" ] && say "nothing matched:$ONLY"
  exit 0
fi

# SELF-DELETED OOM DEATHS. The live-pod pass above only sees pods that still exist, but pods delete
# THEMSELVES again since the 2026-09-10 User-Agent fix — within seconds of printing `fetch=`. A pod
# the OOM-killer took is therefore usually gone before the next poll, and --relaunch never fired:
# on 2026-09-30 eodhd died fetch=137 at 00:17:54, self-deleted between two polls, and was only
# retried by hand. This pass reads the LOGS instead. Any pod launched from this checkout (so
# runpod/launched-pods.log names its vendor) whose log is newer than the lookback, which is no
# longer running and ended in 137/-9, gets the same once-per-vendor retry as the live pass —
# unless a later launch of that vendor exists, which means it was already retried.
retry_gone_ooms() {
  [ -n "$RELAUNCH" ] || return 0
  # No launch log yet = nothing launched from this checkout to retry. Not just a shortcut: on a
  # fresh GitHub runner the file does not exist until launch.sh's first pod, the first watch pass
  # runs seconds before that, and `vendor="$(awk … missing-file)"` below fails — which under
  # _common.sh's `set -e` killed the whole reaper silently (run #83, 2026-12-03, whenever a pod
  # log newer than LOOKBACK_MIN put this loop to work).
  [ -f "$ROOT/runpod/launched-pods.log" ] || return 0
  local key id vendor newer
  for key in $(printf '%s\n' "$LOGKEYS" | grep -E '^[0-9]{8}T[0-9]{6}Z-.+\.log$' || true); do
    [ "${key%%-*}" \< "$SINCE_STAMP" ] && continue
    id="${key##*-}"; id="${id%.log}"
    case " $LIVE_IDS $HANDLED " in *" $id "*) continue ;; esac
    vendor="$(awk -F'\t' -v id="$id" '$3 == id {v = $2} END {print v}' "$ROOT/runpod/launched-pods.log" 2>/dev/null)"
    [ -n "$vendor" ] || continue
    newer="$(awk -F'\t' -v id="$id" -v v="$vendor" 'seen && $2 == v {n = 1} $3 == id {seen = 1} END {print n + 0}' \
             "$ROOT/runpod/launched-pods.log" 2>/dev/null)"
    if [ "$newer" = "1" ]; then HANDLED="$HANDLED $id"; continue; fi
    classify "investopediaclaude-$vendor" "$id"
    [ -n "$EXITCODE" ] || continue              # no exit code in its log yet: look again next pass
    HANDLED="$HANDLED $id"
    case "$EXITCODE" in 137|-9) say "gone  $vendor ($id) — its log ends exit=$EXITCODE but the pod already deleted itself" ;; esac
    maybe_relaunch "investopediaclaude-$vendor" "$EXITCODE"
  done
}

STARTED="$(date +%s)"
SINCE_STAMP="$(date -u -v-"${LOOKBACK_MIN}"M +%Y%m%dT%H%M%SZ 2>/dev/null \
  || date -u -d "-${LOOKBACK_MIN} min" +%Y%m%dT%H%M%SZ)"
while true; do
  PODS="$(list_pods)" || PODS="__ERR__"
  if [ "$PODS" = "__ERR__" ]; then
    say "WARN: pods API unreachable — reaping nothing this pass"
  else
    refresh_logkeys
    LIVE=0; LIVE_IDS=""
    if [ -n "$PODS" ]; then
      while IFS=$'\t' read -r NAME ID; do
        [ -n "${ID:-}" ] || continue
        LIVE=$((LIVE + 1)); LIVE_IDS="$LIVE_IDS $ID"
        matches_only "$NAME" "$ID" || continue
        classify "$NAME" "$ID"
        case "$VERDICT" in
          reap)
            case "$NAME" in investopediaclaude-post) warn_if_stale_m1 ;; esac
            delete_pod "$NAME" "$ID" "$REASON"
            HANDLED="$HANDLED $ID"
            maybe_relaunch "$NAME" "${EXITCODE:-}" ;;
          hold) say "HOLD  ${NAME#investopediaclaude-} ($ID) — $REASON" ;;
          *)    say "wait  ${NAME#investopediaclaude-} ($ID) — $REASON" ;;
        esac
      done <<< "$PODS"
    fi
    retry_gone_ooms
    [ "$LIVE" = "0" ] && say "no investopediaclaude pods running"
    if [ -n "$WATCH" ] && [ -n "$UNTIL_EMPTY" ] && [ "$LIVE" = "0" ]; then
      say "nothing left to watch — done"; exit 0
    fi
  fi

  [ -n "$WATCH" ] || exit 0
  if [ $(( $(date +%s) - STARTED )) -ge "$DEADLINE" ]; then
    say "deadline (${DEADLINE}s) reached — stopping; re-run to keep watching"; exit 0
  fi
  sleep "$POLL"
done
