# low-latency-log-pipeline

A Java log pipeline with an allocation-free hot path, where slow work like database writes is kept off the processing threads. Each log is parsed and grouped into a pattern on a single thread, then stored in ClickHouse in large columnar batches.

When the database slows down or fails, producers wait. Logs are not dropped.

## Architecture

```mermaid
flowchart LR
    subgraph PROD["Producer processes"]
        S1["Simulator 1"]
        SN["Simulator N"]
    end

    subgraph SHM["Shared memory"]
        M1[("Mailbox file 1")]
        MN[("Mailbox file N")]
    end

    subgraph AN["Analyzer process"]
        BR["Bridge thread"]
        RING[("Disruptor ring<br/>65,536 reused slots")]
        PR["Processor<br/>parse · Drain · spike check"]
        SB["Storage batcher<br/>5,000 rows or 100 ms"]
        AE["Alert evaluator<br/>5-min cooldown"]
        subgraph ENG["Engine · virtual threads"]
            SJ["Storage job<br/>retry · bulkhead · breaker"]
            AJ["Alert job<br/>retry · breaker"]
        end
    end

    CH[("ClickHouse")]
    WH["Webhook"]

    S1 --> M1
    SN --> MN
    M1 --> BR
    MN --> BR
    BR --> RING
    RING --> PR
    PR -->|"same slot"| SB
    PR -->|"same slot"| AE
    SB --> SJ
    AE --> AJ
    SJ --> CH
    AJ --> WH
```

## How one log moves

1. A producer writes the log into its own memory-mapped mailbox file. If the mailbox is full, it waits.
2. The bridge thread copies the log into a pre-allocated slot of the Disruptor ring.
3. The processor parses the time, level and service from raw bytes, matches the message to a pattern (Drain), and counts errors per service per second.
4. The storage batcher and the alert evaluator read the same slot after the processor, with no copying.
5. Full batches and alerts go to the engine, which runs each job on a virtual thread with a deadline.
6. ClickHouse inserts carry a deduplication token, so a retried batch is stored once.

## Design choices

| Choice | Why |
|---|---|
| Shared-memory mailbox files | Fastest way for separate processes on one machine to exchange data |
| LMAX Disruptor | Bounded, allocation-free, and several stages read the same event without copies |
| One processor thread, no regex | No locks and no garbage on the hot path |
| Virtual threads for I/O | Waiting on the network never blocks the processing threads |
| Retry, bulkhead, circuit breaker | Survive a slow or failing database without overloading it |
| Dedup token per batch | At-least-once delivery without duplicate rows |

## Results

Measured on a MacBook (Apple Silicon, 10 cores, macOS, JDK 26).

| What | Result |
|---|---|
| Ring + processor throughput (no storage) | 2.62M logs/s; `ArrayBlockingQueue` 2.47M logs/s. The processor is the bottleneck, so the gain is small. |
| Allocation on the processor thread after warm-up | 0.0038 bytes/log |
| ClickHouse stopped and restarted under load | 8,233 logs sent, 8,233 stored, 0 lost |

## Limitations

- **No journal yet.** If the analyzer crashes, logs it has already taken from the mailboxes but not yet stored in ClickHouse are lost. Logs still waiting in the mailbox files survive, because each file keeps its own read position. A write-ahead journal with replay on restart is the planned fix.
- Single machine only.

## Run

Needs JDK 26 and, Maven 3.9 

```bash
mvn package dependency:copy-dependencies
```


```bash
java --enable-preview --enable-native-access=ALL-UNNAMED -cp "pipeline/target/classes:pipeline/target/dependency/*" com.sarbar.pipeline.PipelineMain
```

In another terminal, start a producer. Use a different `source` for each extra producer. Scenarios: `steady`, `burst`, `error_spike`.

```bash
java --enable-preview --enable-native-access=ALL-UNNAMED -cp agent-client/target/classes com.sarbar.agent.sim.Simulator source=1 rate=10000 duration=60 scenario=steady out=shm:data/shm
```

## Layout

- `agent-client`: mailbox file format, writer and log simulator. No dependencies.
- `pipeline`: bridge, ring, processor, engine, storage and alerts. Correctness checks (ring stress, parser, Drain, batcher, outage test) are plain `main` programs under `src/test`.
