# Changelog

All notable changes to Scapolite will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.3] - 2027-01-02

### Fixed
- Sandwich detection made one alert for every combination of an earlier transaction and a victim, so a busy pool
  exhausted memory: 2,000 swaps on one router from 100 senders took 5 GB and gave a 599 MB report, and 3,000 swaps
  from 300 senders ended out of memory at a 9 GB limit. There is now one alert for a front-run and a back-run on a
  slot. The same 2,000 swaps take 62 MB and give a 7.5 MB report; 20,000 swaps from 2,000 senders finish in 2 s.
- An ETH transfer to a contract could run in the same wave as an unknown call to that contract, which may spend the
  contract's balance. The two are now ordered, as the README says of every access.
- An empty or `null` `gasPrice` or `maxPriorityFeePerGas` hid the fee given under another accepted name.

### Added
- Sandwich alerts have `victims`, `victim_count` and `sandwich_count`, and the description says when an alert covers
  more than one victim or earlier front-runs of the same sender. `tx_hashes` still holds one front-run, victim and
  back-run.

## [0.3.2] - 2027-01-02

### Fixed
- `scapolite -version` and the reports said 0.3.0 in the 0.3.1 release.
- A transaction with `"data": null`, `""` or `"0x"` and its calldata in `input` was read as a plain transfer, so calls
  that conflict could run in the same wave. `input` is now read whenever `data` is empty.

## [0.3.1] - 2026-12-24

### Fixed
- Schedules that ran conflicting transactions in the same wave:
  - a call with an unknown selector was ordered only against other such calls, not against decoded calls or explicit
    slots of the same contract; calls with one to three bytes of calldata counted as plain transfers;
  - fast mode looked only at the recipient and missed contracts named in the slot footprint or the access list;
  - `0x1`, `0x01` and the padded form of a slot, and addresses without `0x`, were different keys;
  - a sender whose fee is given only as `maxFeePerGas` was not linked to transactions that change its balance;
  - transactions built by hand with calldata but no slots were taken as independent.
- Transactions added after `BuildGraph` were missing from the schedule, and `AddExplicitDependency` was forgotten when
  the graph was built again, which `Analyze` always does.
- Two transactions without a hash that differ only in the fee (a replacement) were merged into one. The derived hash now
  covers every field, so hashes of generated pools change.
- A zero priority fee was read as the full gas price in MEV detection and replacement order.
- An unaffordable transfer still credited its recipient in the balance check.
- Sandwich detection took cubic time and the worker simulation quadratic time and memory for every worker: 5,000 swaps
  on one pool did not finish in 90 seconds.
- Ingestion ignored data after the array and accepted `null`, entries without `from`, amounts above 256 bits and gas
  limits that overflow the totals.
- Files are written through a temporary file, so a failed export keeps the old one. Write errors on stdout are reported.
- `-h` exits with 0. Extra arguments, a negative `-gen` and `-gen` together with `-f` are errors.
- Control characters from the input are escaped in the text report.

### Changed
- README: the speedup is a property of the schedule, not measured execution, and the limits of footprint inference are
  listed. Transactions left out because of a repeated hash are reported on stderr.

## [0.3.0] - 2026-12-22

### Changed
- Duplicate-edge checks during graph construction are an O(1) set lookup instead of a scan of the source transaction's edge list. A hot slot written once and read by every later transaction made that scan quadratic: `BenchmarkBuildGraph_HotSlot5000Tx` went from 115 ms to 32 ms per build (Apple M4, heavily loaded machine; the ratio is the reliable part). Schedules and JSON reports are unchanged: `-gen` pools of 25, 300 and 2000 transactions, three seeds, both modes, compared byte for byte apart from `schedule_latency_us`.

### Added
- `FuzzWaveScheduleRespectsConflicts` checks every schedule against an independent O(n^2) oracle: two transactions sharing a sender, or a storage slot that at least one of them writes (deep mode) or a target contract (fast mode), must land in strictly ordered waves, and every transaction must be scheduled exactly once. 370,000 executions, no violation.
- `FuzzIngestAndSchedule` runs hostile mempool JSON through ingestion, both scheduling modes, MEV detection and the dump and re-ingest round trip. 3 million executions, no panic, cycle or round-trip failure.
- `BenchmarkBuildGraph_HotSlot5000Tx` and `BenchmarkBuildGraph_HotRecipient5000Tx` for contended pools.

## [0.2.0] - 2026-11-20

### Added
- `pkg/evm`: typed transactions with access modes, ERC-20 `transfer`, `transferFrom` and `approve` decoding, native value transfers, contract creation, EIP-2930 access lists, and AMM swap and WETH selectors for footprint inference.
- Conflict DAG (`conflict_dag.go`) over storage slots, balances, nonces and contract creation keys. It models read-after-write, write-after-read and write-after-write hazards, sender nonce ordering, and overdraft checks against initial balances.
- Explicit cycle detection and gas-weighted critical path analysis, with a work-stealing efficiency estimate for the `-workers` setting.
- MEV detector (`mev.go`) for sandwich attacks, priority-fee frontrunning, backrunning and contention hotspots.
- CLI: `-gen` for deterministic synthetic mempools, `-out` for exporting them, `-bench` for multi-size scheduler benchmarks, `-seed`, and `-json` reports.
- Tests for ERC-20 parallelism, balance hazards, cycle detection, critical path, MEV detection, JSON round trips, concurrent scheduling under the race detector, and the CLI.

## [0.1.0] - 2026-11-08

### Added
- Scratch implementation of EVM transaction dependency DAG scheduler in pure Go.
- Kahn's algorithm topological sorting and cycle detection engine.
- Sequential sender nonce ordering preservation.
- Fine-grained SSTORE / SLOAD storage slot conflict detection (RAW, WAR, WAW hazards).
- Parallel execution wave partitioner calculating theoretical block multi-core speedup.
- Dual Operational Procedures:
  - `--mode=fast`: Coarse-grained contract and recipient address contention for maximal scheduler throughput.
  - `--mode=deep`: Fine-grained storage slot footprint tracking and multi-core parallel wave scheduling.
- Deterministic synthetic mempool generator for high-load benchmarks.
- Structured JSON and NDJSON output formats for block builder pipelines.

