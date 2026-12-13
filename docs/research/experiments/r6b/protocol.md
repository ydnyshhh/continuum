# Local systems benchmark protocol

Use the archived, provider-free runtime. Record its Git revision, archive digest, and measurement driver digest for every trial. Run each trial as a separate process on a fresh WSL2 ext4 working directory. Keep the original campaign or workspace ledger and the canonical raw attempt stream outside the timed execution intervals. OS caches and other host activity are uncontrolled. Keep the capacity run and the smaller repeated comparisons as separate cohorts.

| Profile | Jobs per trial | Workers | Trials per setting |
| --- | ---: | --- | ---: |
| Durable mock capacity | 10,000 | 32 | 1 |
| Matched durable mock | 512 | 1, 8 | 5 |
| Matched controlled workspace | 128 | 1, 4, 8 | 5 |

Run each profile's one-worker case using the same durable execution path. Randomize the order within repeats using seed 91827. Each mock job restores and checks its immutable plan, admits one action, writes a unique result to CAS, and verifies accepted bytes and the ledger. The workspace trials use the same four-arm report fixture with two actions charged per attempt. Require score parity, exact accepted units, complete result provenance, and zero duplicate accepts, unresolved usage, or provider calls.

Record admission, execution, audit, and ledger timings separately. Within each matched tier compute speedup from median execution wall time at one worker divided by median execution wall time at the selected worker count. Divide speedup by that worker count for efficiency. Report phase timings, comparable storage and process measurements where available, and range across trials. Process peak RSS includes all operations in a trial process. CPU utilization for the mock measures execution process CPU seconds divided by execution wall seconds. Storage bytes per result include the retained ledger and CAS. The workspace profile does not instrument per-process CPU time or cache hits, and the mock does not measure OS page-cache hits. The matched workspace storage comparison in the fidelity study is a separate boundary.

The 10,000-job run checks capacity and accounting once. The smaller repeated cohorts measure local scaling. The previously verified two-host remote campaign tested a different workload and topology. Retain it as platform context for the research report. A matched fresh two-host comparison, 64/128-worker runs, and paid inference require separate gates.
