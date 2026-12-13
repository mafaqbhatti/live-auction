#!/usr/bin/env bash
# Produces every file in results/ on YOUR machine (tests, race test, transcript, benchmark, charts, report).
# Usage:  bash run_all.sh            (full benchmark, a few minutes)
#         bash run_all.sh --quick    (smoke test of the whole pipeline)
set -euo pipefail
cd "$(dirname "$0")"
PY="${PYTHON:-python3}"
BENCH_ARGS=""
[ "${1:-}" = "--quick" ] && BENCH_ARGS="--quick"
mkdir -p results

echo "== 1/6  tests";            $PY -m unittest discover -s tests -v 2>&1 | tee results/test_output.txt
echo "== 2/6  race test";        $PY tools/race_test.py --save
echo "== 3/6  client transcript"; $PY tools/make_transcript.py > /dev/null && echo "wrote results/client_session_transcript.txt"
echo "== 4/6  benchmark";        $PY tools/benchmark.py $BENCH_ARGS
echo "== 5/6  charts";           $PY tools/plot_results.py
echo "== 6/6  report";           $PY tools/make_report.py
echo
echo "Done. Now fill docs/HARDWARE_SPEC.md, the [FILL] items in docs/DESIGN_NOTE.md and docs/CONTRIBUTION_LOG.md."
