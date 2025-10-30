Design Document
====================

This document defines the architecture and design for a Rust-based benchmarking
tool to measure **S3 single-object read performance**.
The benchmark quantifies latency, throughput, and concurrency scaling limits
for a *single S3 object*, focusing on user-visible behavior rather than
internal AWS metrics.

The tools supports AWS S3 and GCS. More backends may be added if there is a
way to obtain computers close to the storage endpoints.

Please read README.md for a high-level outline of the tool's purpose and usage.

## 1. Terminology and Clarifications

### TTFB (Time To First Byte)
TTFB = time from **request send** (post-TLS handshake) to **first response
byte**. It measures the latency component of a request excluding full payload
transfer.

### Range Reads
HTTP `Range` headers allow partial reads of an object, e.g.:
```
Range: bytes=0-1048575
```
Smaller ranges expose control-plane and per-request overhead; larger ranges
approach throughput saturation.
Empirically useful sizes: **128 KB â�� 32 MB**, with 1-8 MB typical sweet spot.

### Parallel Streams
S3 backend partitions can service many simultaneous I/O requests.  
The benchmark must explore concurrency up to **1024+ parallel range reads** to
expose the saturation point.

---

## 2. Goals and Scope

### Primary Goals
1. Measure **latency distribution** (TTFB + total) for single range reads.
2. Characterize **concurrency scaling** with many parallel range reads.
3. Identify the **throughput ceiling** per object (partition bandwidth).
4. Determine **max useful concurrency** before diminishing returns.
5. Evaluate **object size sensitivity** (128 MB, 1 GB, 10 GB).

### Out of Scope (for now)
- Multi-object or multi-prefix scaling.
- PUT/POST or write benchmarks.
- Cross-region or multi-account testing.

---

## 3. Architecture

### Components

The tool gets compiled into a single executable. The executable can be run
in either "orchestrator" mode (--orchestrate) or "benchmark" mode (--benchmark).

| Component | Description |
|------------|--------------|
| **Orchestrator** | CLI run locally. Provisions one or more EC2/GC VM in the
target region, deploys the Runner(s), collects results. |
| **Runner** | Executes the benchmark from within the region (same AZ if
possible). Performs HTTP range reads and logs metrics. |

### Communication
- The orchestrator launches a set of VMs in the target region.
- The orchestrator copies the executables to the VM(s) and launches them
  by way of a startup script ("runners").
- The orchestrator launches one special ("init-runner") that is responsible
  for creating the test bucket and uploading the test objects.
- The remaining runners wait for a signal (the presence of a special object)
  before starting the benchmark. The init-runner creates this object once the
  test objects are uploaded.
- For measuring maximum useful concurrency for range reads, the runners need
  to coordinate to gradually increase concurrency across all runners. This is
  done by the init-runner writing special "control" objects to the test
  bucket that the other runners poll for.
- When the benchmark runs are complete, the runners write their results into
  the S3 test bucket and coordinate via the init-runner until they are all
  done with their work.
- The init runner writes a control object to S3 to indicate to the orchestrator
  that all runner VMs can be terminated.


