# results/

Empty on purpose. Run `bash run_all.sh` (or the commands in the top-level README) on **your** machine; it creates:

| file | produced by |
|---|---|
| `test_output.txt` | unit / integration / robustness tests |
| `race_test_output.txt` | `tools/race_test.py --save` |
| `client_session_transcript.txt` | `tools/make_transcript.py` |
| `benchmark_raw.csv`, `benchmark_summary.csv`, `benchmark_summary.md`, `benchmark_meta.json` | `tools/benchmark.py` |
| `chart_*.png` | `tools/plot_results.py` |
| `REPORT.md` | `tools/make_report.py` |

Do not copy numbers from anywhere else: the handout requires measurements from one machine whose hardware you state in `docs/HARDWARE_SPEC.md`.
