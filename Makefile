# Convenience targets (Linux / macOS / WSL2).  On native Windows run the python commands directly (see README).
PY ?= python3

.PHONY: all test race transcript bench bench-quick plot report clean serve

all: test race transcript bench plot report

test:
	mkdir -p results
	$(PY) -m unittest discover -s tests -v 2>&1 | tee results/test_output.txt

race:
	$(PY) tools/race_test.py --save

transcript:
	$(PY) tools/make_transcript.py

bench:
	$(PY) tools/benchmark.py

bench-quick:
	$(PY) tools/benchmark.py --quick

plot:
	$(PY) tools/plot_results.py

report:
	$(PY) tools/make_report.py

serve:
	$(PY) -m auction.server --port 8888

clean:
	rm -rf results/*.csv results/*.md results/*.png results/*.txt results/*.json results/*.jsonl
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
