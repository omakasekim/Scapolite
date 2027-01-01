# Scapolite: EVM Mempool Transaction Dependency DAG Scheduler

Scapolite is an EVM transaction scheduler written in pure Go with zero external dependencies. It analyzes pending mempool transactions, decodes state access footprints (contract addresses, read slots, and write slots), and constructs a Directed Acyclic Graph (DAG) to partition transactions into non-conflicting parallel execution waves.

Engineered as a complementary scheduling engine for `rusty-chain-kit` and parallel EVM block builders, Scapolite resolves state hazards (Read-After-Write, Write-After-Read, Write-After-Write) before transaction execution. On its synthetic mempools the resulting schedules are 3x to 8x shorter than sequential execution, counted in gas on 8 simulated workers; Scapolite does not execute transactions itself.

Footprints are derived from the transaction alone (calldata, access list, explicit slots), not from a trace. See [Limits](#limits) before you rely on a schedule.

---

## Architectural Overview

```
Pending Mempool Transactions (JSON / RPC)
        |  EVM Transactions (From, To, Nonce, ReadSlots, WriteSlots)
        v
+-----------------------------------------------------------+
| Scapolite Dependency Analysis Pipeline                    |
|                                                           |
| 1. Nonce Sequence Ordering                                |
|    - Groups by sender account: Nonce(i) -> Nonce(i+1)     |
|                                                           |
| 2. State Hazard Detection Engine                          |
|    - Mode Fast: Coarse contract address contention        |
|    - Mode Deep: Fine-grained SSTORE / SLOAD slot tracking |
|    - Flags RAW, WAR, and WAW memory dependencies          |
|                                                           |
| 3. Topological Wave Partitioner (Kahn's Algorithm)        |
|    - In-degree 0 isolation for immediate multi-core dispatch|
|    - Iterative dependency clearance (~270 us / 1000 txs)  |
|    - Validates absence of cyclic dependencies             |
+-----------------------------------------------------------+
        |
        v
Parallel Execution Schedule (Wave 1 || Wave 2 || ... || Wave N)
```

---

## Technical Specifications

| Dimension / Metric | Scapolite v0.3.3 Specification |
| :--- | :--- |
| **Language & Runtime** | Go 1.23 or later (Standard Library Only) |
| **External Dependencies** | 0 external packages (Standard Library sort, sync, crypto, encoding) |
| **Graph Construction Latency** | ~1.86 ms / 1,000 transactions (`BenchmarkBuildGraph_1000Tx`, Apple M4) |
| **Wave Partitioning Latency** | ~266 us / 1,000 transactions (`BenchmarkComputeParallelWaves_1000Tx`, Apple M4) |
| **Theoretical Concurrency** | 3.09x - 7.92x gas-weighted speedup over sequential EVM (`scapolite -bench 100,1000,5000`, 8 workers) |
| **Cycle Detection** | Complete validation via iterative in-degree topological reduction |
| **State Contention Types** | Nonce sequences, SLOAD/SSTORE Read-After-Write, Write-After-Write |

---

## Dual Operational Procedures

Scapolite provides two explicit scheduling procedures balancing scheduling latency against execution concurrency:

### Procedure 1: Coarse-Grained Address Contention (`--mode=fast`)
- **Execution**: `scapolite -mode=fast -f mempool.json`
- **Behavior**: Treats entire contract addresses and recipient accounts as single locks: the recipient and every contract named in the slot footprint or the access list. If two transactions interact with the same smart contract, they are scheduled in sequential waves.
- **Latency**: About 90 microseconds for the 25-transaction demo batch on Apple M4 (`scapolite -mode=fast`, graph build plus wave partitioning).
- **Target Environments**: Low-complexity ERC-20 transfers and high-throughput L2 sequencers prioritizing minimal scheduling overhead.

### Procedure 2: Fine-Grained Storage Slot Scheduling (`--mode=deep`)
- **Execution**: `scapolite -mode=deep -f mempool.json`
- **Behavior**: Tracks explicit 32-byte storage slots (`SSTORE` writes and `SLOAD` reads). Multiple transactions calling the same contract (e.g., Uniswap pool swaps touching distinct tick ranges or disjoint user balances) execute concurrently within the same parallel wave.
- **Speedup**: 6.94x gas-weighted speedup at 1,000 synthetic transactions and 7.92x at 5,000 (`scapolite -bench 1000,5000`, 8 workers).
- **Target Environments**: MEV block building, high-contention DeFi execution engines, and multi-core validator nodes.

---

## CLI Reference & Usage

### 1. Build from Source
```bash
go build -v -o bin/scapolite ./cmd/scapolite
```

### 2. Schedule a Synthetic Mempool Demo
```bash
./bin/scapolite -mode=deep
```

Output (abridged; timings vary by machine):
```
Scapolite v0.3.3 - EVM Dependency DAG Scheduler [deep mode]
Scheduled 25 transactions (2079665 gas) into 9 parallel waves in 157µs
--------------------------------------------------------------------------------
Max Concurrency:      7 concurrent tx/wave
Theoretical Speedup:  2.78x (tx-count) | 2.00x (gas-weighted critical path)
Wave Gas Efficiency:  1.82x wave-barrier speedup | 26.0% peak-width efficiency
Worker Simulation:    8 cores -> 1.82x wave-barrier (22.7% util) | 2.00x work-stealing (25.0% util)
Dependencies:         36 total (14 storage, 15 nonce, 7 balance)
Critical Path:        9 hops | 1039045 gas (8 txs on gas-critical chain)
--------------------------------------------------------------------------------

Parallel Execution Waves:
  Wave  1 ( 7 txs,  617948 gas, imbal 1.87x): 0x2bb36c0e.., 0xbc471b91.., 0xf60b9dc8.., 0xb3f5aa1a.., 0xca3d3cc9.., 0xb039baad.., 0x1be642e6..
  Wave  2 ( 2 txs,  242982 gas, imbal 1.48x): 0x1250076c.., 0x43ca034a..
  Wave  3 ( 3 txs,  283210 gas, imbal 1.64x): 0x57bfb68f.., 0x2cefd41c.., 0xdae4772a..
  ...
... and 1 more waves

Top Contention Hotspots (5):
  0x7a250d5630b4cf539739df2c5dacb4c659f2488d:amm:reserve_or_tick (edges=4, writes=5, reads=5, txs=5)
  ...

MEV & Frontrunning Alerts Detected (9):
  [HIGH] SANDWICH_ATTACK: Sandwich attack detected on 0x7a250d5630b4cf539739df2c5dacb4c659f2488d:amm:reserve_or_tick: ...
  ...
```

### 3. Generate Benchmark Mempool & Export
```bash
./bin/scapolite -gen 500 -out mempool_500.json
./bin/scapolite -f mempool_500.json -mode=deep -json
```

---

## Benchmarks

Microbenchmarks measured on Apple M4 (`go test -bench . -run xxx ./pkg/dag/`, v0.2.0):

```
goos: darwin
goarch: arm64
pkg: github.com/omakasekim/Scapolite/pkg/dag
cpu: Apple M4
BenchmarkDAGConstruction-10                	     624	   1789663 ns/op	 2348554 B/op	   22739 allocs/op
BenchmarkWavePartitioning-10               	   10000	    112636 ns/op	   53632 B/op	     203 allocs/op
BenchmarkWorkerSimulation_500Tx-10         	     939	   1287886 ns/op	  139304 B/op	     264 allocs/op
BenchmarkBuildGraph_1000Tx-10              	     673	   1856828 ns/op	 2057287 B/op	   17329 allocs/op
BenchmarkComputeParallelWaves_1000Tx-10    	    4485	    266469 ns/op	   88168 B/op	     267 allocs/op
```

These figures are from a quiet machine. On 2026-12-24, on a heavily loaded one, graph construction took 6.5 to 7.5 ms and wave partitioning about 1.0 ms per 1,000 transactions, the same as v0.3.0 measured in turn with it. Worker simulation is about four times faster than in v0.3.0 (1.4 ms against 5.5 ms for 500 transactions in that comparison), and `-gen 20000` takes about 1 s of CPU time instead of 14 s.

Contended pools (v0.3.0, `pkg/dag/hotslot_bench_test.go`): with one slot written once and read by 4,999 later transactions, `BenchmarkBuildGraph_HotSlot5000Tx` dropped from 115 ms to 32 ms per build once duplicate-edge checks became a set lookup instead of a scan of the writer's edge list. Both runs were taken on a heavily loaded machine, so the ratio is more reliable than the absolute times.

---

## Supply-Chain & Code Quality Verification

All commits undergo automated supply-chain auditing via `repo_guard.py`:
- 0 tracking of sensitive credentials or tokens.
- 0 invisible unicode characters or bidirectional overrides.
- Pinned GitHub Actions dependencies with strict read-only tokens.

Run verification locally:
```bash
python3 .github/scripts/repo_guard.py .
go test -v -race -cover ./...
go test -run '^$' -fuzz FuzzWaveScheduleRespectsConflicts -fuzztime 60s ./pkg/dag
go test -run '^$' -fuzz FuzzIngestAndSchedule -fuzztime 60s ./pkg/dag
```

---

## Limits

- A call with an unknown selector and no slots or access list may touch anything in its contract, so it is ordered against every other access to that contract. What it does to other contracts, or to ETH balances through internal transfers, is not visible.
- Swaps are tracked per router, not per pool or token balance. Calls into a contract that is deployed in the same batch are not linked to its creation.
- An access list or explicit slots are taken as the complete footprint, although an access list only warms slots. Decoded token balances (`erc20:bal:...`) and raw slot numbers of the same contract are different keys and are not compared.
- An executor must therefore still validate reads and writes (as optimistic schedulers do) and run a transaction again when a prediction was wrong.
- Input must be one JSON array, every transaction needs `from`, amounts fit 256 bits and gas limits stay below 2^40. Transactions that repeat an earlier hash are left out, with a warning.
- Exit code 0: scheduled. 1: unreadable input or failed output. 2: bad command line.

## 0.2.0: Conflict DAG, MEV Detection and Benchmarks

```bash
# Deterministic 500-transaction mempool, exported then scheduled
scapolite -gen 500 -seed 7 -out mempool.json
scapolite -f mempool.json -mode deep -workers 16 -json > schedule.json

# Address-level scheduling compared with slot-level scheduling
scapolite -f mempool.json -mode fast
scapolite -f mempool.json -mode deep

# Scheduler throughput across batch sizes
scapolite -bench 100,500,1000,5000 -json
```

Deep mode builds the conflict DAG over storage slots, balances, nonces and contract creation keys. It reports parallel waves, the gas-weighted critical path, speedup and efficiency for the configured worker count, and MEV alerts covering sandwiches, priority-fee frontrunning and contention hotspots.

A sandwich alert covers all victims between one front-run and one back-run. `tx_hashes` holds the front-run, the first victim and the back-run, `victim_count` the number of victims, and `sandwich_count` the pairs of a victim and a front-run on that slot, including earlier transactions of the same sender. `victims` lists up to 16 victims per alert, and more where no other alert names them: every sandwiched transaction is named at least once. When `victim_count` is larger than the list, the hotspot alert of the same slot has all its writers.

## License

Copyright (c) 2026 Jeong Hoon Kim (Aether Systems & Research Lab). All rights reserved.  
Released under the [MIT License](LICENSE).

