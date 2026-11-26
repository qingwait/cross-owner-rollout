# Cross-owner scoring for shared-machine rescheduling

Python implementation for *Cross-Owner Scoring in Proposal-Bounded Rollout for Shared-Machine Rescheduling*. The scheduler ranks up to eight proposals against a default continuation. Owner-only scoring uses the requesting owner's predicted tardiness change. Cross-owner scoring sums the changes across owners.

## Run locally

Use Python 3.11 from the repository root. The simulator, checker and analysis use the standard library.

Run the selection tests and a six-run example (one shop scenario, two continuation policies, three scoring rules).

~~~powershell
python code/test_veto.py
python code/run_experiments.py --block small --workers 1 --limit 1
~~~

The main generated-shop study (Table I, panel A) contains 432 scenarios. Run
`python code/run_core.py --limit 1` for one paired replay or
`python code/run_core.py` for all four scoring/continuation combinations on every scenario.
The runner checks each terminal score against the archived value.

To reproduce the owner-veto comparison, run both synthetic workloads, then analyze the completed records.

~~~powershell
python code/run_experiments.py --block small --workers 4
python code/run_experiments.py --block large --workers 4
python code/analyze_results.py
~~~

The manifest lists 396 synthetic scenarios from 44 base shops. Six runs per scenario yield 2,376 schedules. The checker reconstructs feasibility and tardiness. Compressed records appear in raw/ and summaries in results/. The analysis resamples base shops and produces 792 paired scenario-by-continuation rows. Archived estimates and pairings for comparison are in reference/. The small workload corresponds to the paper's owner-veto table. Separate public-benchmark and CP-SAT studies are outside this release.

## License

The code and included synthetic scenarios are released under the MIT License.
