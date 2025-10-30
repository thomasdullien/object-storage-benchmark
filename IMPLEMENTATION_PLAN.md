# Storage Bench - Detailed Implementation Plan

## Table of Contents
1. [Overview and Goals](#overview-and-goals)
2. [Technology Stack](#technology-stack)
3. [Project Structure](#project-structure)
4. [Module Architecture](#module-architecture)
5. [Implementation Phases](#implementation-phases)
6. [Technical Specifications](#technical-specifications)
7. [Coordination Protocol](#coordination-protocol)
8. [Data Schemas](#data-schemas)
9. [Testing Strategy](#testing-strategy)
10. [Future Enhancements](#future-enhancements)

---

## 1. Overview and Goals

This document provides a detailed implementation plan for `storage-bench`, a Rust-based benchmarking tool to measure S3/GCS single-object read performance.

### Primary Objectives
1. Measure **latency distribution** (TTFB + total latency) for single range reads (cold & warm)
2. Characterize **concurrency scaling** with parallel range reads
3. Identify **throughput ceiling** per object
4. Determine **maximum useful concurrency** before diminishing returns
5. Evaluate **object size sensitivity** (128 MB, 1 GB, 10 GB)
6. Implement **self-check mode** to validate client-side performance

### Design Principles
- **Single binary** with dual modes: orchestrator and runner
- **Cloud-native**: Provisions VMs, deploys binaries, collects results automatically
- **Coordination via S3/GCS**: Runners coordinate through control objects
- **Statistical rigor**: Non-parametric methods with adequate sample sizes
- **Configurability**: Sensible defaults with extensive CLI customization

---

## 2. Technology Stack

### Core Dependencies

```toml
[dependencies]
# CLI & Configuration
clap = { version = "4.5", features = ["derive", "env"] }
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
toml = "0.8"

# Async Runtime
tokio = { version = "1.40", features = ["full"] }
tokio-util = { version = "0.7", features = ["codec"] }

# HTTP Stack
hyper = { version = "1.4", features = ["full"] }
hyper-util = { version = "0.1", features = ["full"] }
hyper-rustls = "0.27"
rustls = "0.23"
h2 = "0.4"
tower = "0.4"

# AWS SDK
aws-config = "1.5"
aws-sdk-ec2 = "1.70"
aws-sdk-s3 = "1.50"
aws-sdk-sts = "1.40"
aws-sdk-ssm = "1.40"  # For Systems Manager (optional)
aws-smithy-runtime-api = "1.7"

# GCP SDK
google-cloud-storage = "0.20"
google-cloud-compute = "0.8"

# Metrics & Histograms
hdrhistogram = "7.5"

# Utilities
anyhow = "1.0"
thiserror = "1.0"
bytes = "1.7"
futures = "0.3"
pin-project = "1.1"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
chrono = "0.4"
uuid = { version = "1.10", features = ["v4"] }

# System utilities
nix = { version = "0.29", features = ["resource", "sched"] }  # For setrlimit, CPU affinity
```

### Build Tools
- **Rust 1.75+** (for latest async features)
- **Cross-compilation**: Use `cross` or `cargo-zigbuild` for building Linux binaries on non-Linux hosts

---

## 3. Project Structure

```
storage-bench/
├── Cargo.toml
├── Cargo.lock
├── README.md
├── DESIGN.md
├── IMPLEMENTATION_PLAN.md
├── src/
│   ├── main.rs                    # Entry point, mode dispatch
│   ├── cli.rs                     # CLI argument parsing
│   ├── config.rs                  # Configuration structures
│   │
│   ├── orchestrator/              # Orchestrator mode
│   │   ├── mod.rs
│   │   ├── aws.rs                 # AWS EC2 provisioning
│   │   ├── gcp.rs                 # GCP GCE provisioning
│   │   ├── deploy.rs              # Binary deployment to VMs
│   │   ├── collect.rs             # Result collection from S3/GCS
│   │   └── vm_scaler.rs           # Auto-scale VM count based on concurrency
│   │
│   ├── runner/                    # Runner mode
│   │   ├── mod.rs
│   │   ├── init.rs                # Init-runner specific logic
│   │   ├── worker.rs              # Worker-runner logic
│   │   ├── coordination.rs        # Poll control objects from S3/GCS
│   │   └── system_setup.rs        # CPU affinity, rlimits, etc.
│   │
│   ├── benchmarks/                # Benchmark implementations
│   │   ├── mod.rs
│   │   ├── latency.rs             # Cold/warm latency distribution
│   │   ├── concurrency.rs         # Concurrency ceiling (adaptive + fixed)
│   │   ├── throughput.rs          # Throughput ceiling with large ranges
│   │   └── self_check.rs          # Self-check mode (iperf-like, /dev/zero TLS)
│   │
│   ├── http_client/               # HTTP client & TTFB measurement
│   │   ├── mod.rs
│   │   ├── client.rs              # Hyper client with h2/rustls
│   │   ├── ttfb.rs                # TTFB measurement logic
│   │   └── presign.rs             # Presigned URL generation
│   │
│   ├── metrics/                   # Metrics collection & histograms
│   │   ├── mod.rs
│   │   ├── histogram.rs           # HDR histogram wrappers
│   │   └── output.rs              # JSON serialization
│   │
│   ├── coordination/              # Coordination via S3/GCS objects
│   │   ├── mod.rs
│   │   ├── state.rs               # State machine definitions
│   │   ├── control_objects.rs    # Control object read/write
│   │   └── polling.rs             # Polling logic with backoff
│   │
│   └── cloud/                     # Cloud provider abstractions
│       ├── mod.rs
│       ├── provider.rs            # Trait definitions
│       ├── aws_impl.rs            # AWS implementation
│       └── gcp_impl.rs            # GCP implementation
│
├── tests/
│   ├── integration/
│   │   ├── orchestrator_test.rs
│   │   ├── runner_test.rs
│   │   └── end_to_end_test.rs
│   └── unit/
│       ├── http_client_test.rs
│       ├── coordination_test.rs
│       └── metrics_test.rs
│
└── scripts/
    ├── build.sh                   # Build script for cross-compilation
    └── test_local.sh              # Local testing script (mock S3 with MinIO)
```

---

## 4. Module Architecture

### 4.1 CLI Module (`cli.rs`)

**Purpose**: Parse command-line arguments and dispatch to orchestrator or runner mode.

**Key Structures**:
```rust
#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    mode: Mode,
}

enum Mode {
    Orchestrate(OrchestrateArgs),
    Run(RunArgs),
}

#[derive(Args)]
struct OrchestrateArgs {
    /// Cloud provider (aws or gcp)
    #[arg(long)]
    provider: CloudProvider,

    /// S3 bucket or GCS bucket for test objects
    #[arg(long)]
    bucket: String,

    /// Region/location for VMs and storage
    #[arg(long)]
    region: String,

    /// Object sizes to test (comma-separated, e.g., "128MB,1GB,10GB")
    #[arg(long, default_value = "128MB,1GB,10GB")]
    object_sizes: String,

    /// Range read sizes (comma-separated, e.g., "64KB,128KB,1MB,8MB")
    #[arg(long, default_value = "64KB,128KB,1MB,8MB")]
    range_sizes: String,

    /// Range sizes for throughput test (comma-separated)
    #[arg(long, default_value = "64MB,128MB")]
    throughput_range_sizes: String,

    /// Sample count for latency distribution
    #[arg(long, default_value = "1000")]
    latency_samples: usize,

    /// Concurrency levels (comma-separated) or "adaptive"
    #[arg(long, default_value = "adaptive,1,2,4,8,16,32,64,128,256,512,1024,2048")]
    concurrency_levels: String,

    /// Maximum concurrency for adaptive search
    #[arg(long, default_value = "2048")]
    max_concurrency: usize,

    /// VM instance type (AWS: c5n.large, GCP: n2-highcpu-4)
    #[arg(long)]
    instance_type: Option<String>,

    /// Output directory for results
    #[arg(long, default_value = "./results")]
    output_dir: PathBuf,

    /// Run self-check mode
    #[arg(long, default_value = "true")]
    self_check: bool,
}

#[derive(Args)]
struct RunArgs {
    /// Runner role: init or worker
    #[arg(long)]
    role: RunnerRole,

    /// S3/GCS bucket for coordination
    #[arg(long)]
    bucket: String,

    /// Region/location
    #[arg(long)]
    region: String,

    /// Benchmark configuration (JSON passed by orchestrator)
    #[arg(long)]
    config: String,
}

enum RunnerRole {
    Init,
    Worker,
}

enum CloudProvider {
    Aws,
    Gcp,
}
```

### 4.2 Orchestrator Module (`orchestrator/`)

**Purpose**: Provision VMs, deploy binaries, coordinate benchmark execution, and collect results.

**Key Components**:

1. **VM Provisioning** (`aws.rs`, `gcp.rs`)
   - Launch EC2 instances or GCE VMs
   - Configure security groups/firewall rules
   - Set up IAM roles/service accounts for S3/GCS access
   - Wait for instances to be ready (status checks)

2. **VM Scaler** (`vm_scaler.rs`)
   - Calculate required VM count based on target concurrency
   - Heuristic: Each VM can handle ~256-512 concurrent connections reliably
   - Formula: `vm_count = ceil(max_concurrency / 256)`

3. **Deployment** (`deploy.rs`)
   - Copy binary to VMs via SCP or cloud storage
   - Generate startup scripts with appropriate arguments
   - Launch init-runner on first VM
   - Launch worker-runners on remaining VMs

4. **Result Collection** (`collect.rs`)
   - Poll S3/GCS for completion signal
   - Download result JSON files
   - Aggregate and save to local output directory
   - Clean up VMs and test bucket (optional)

**Workflow**:
```
1. Parse CLI args
2. Authenticate with cloud provider
3. Create test bucket (if not exists)
4. Calculate required VM count
5. Provision VMs
6. Build/upload binary to cloud storage
7. Deploy binary to VMs
8. Start init-runner (VM #0)
9. Start worker-runners (VMs #1-N)
10. Poll for completion signal
11. Collect results
12. Terminate VMs
13. Output summary
```

### 4.3 Runner Module (`runner/`)

**Purpose**: Execute benchmarks from within the cloud region.

**Key Components**:

1. **System Setup** (`system_setup.rs`)
   - Set `RLIMIT_NOFILE` to high value (e.g., 65536)
   - Pin threads to CPU cores for consistent performance
   - Disable CPU frequency scaling (if possible)

2. **Init Runner** (`init.rs`)
   - Create test objects in S3/GCS
   - Write "ready" control object
   - Coordinate concurrency ramp-up for worker runners
   - Write "complete" control object when all workers finish
   - Upload own results

3. **Worker Runner** (`worker.rs`)
   - Wait for "ready" signal
   - Execute benchmarks based on control objects
   - Upload results to S3/GCS
   - Write "worker-done" control object

4. **Coordination** (`coordination.rs`)
   - Poll S3/GCS for control objects
   - Exponential backoff for polling (100ms -> 1s)
   - Parse control object instructions

**Runner Workflow**:
```
Init-runner:
1. System setup (rlimits, affinity)
2. Create test objects (128MB, 1GB, 10GB)
3. Generate presigned URLs
4. Write "ready" control object
5. Execute own benchmarks
6. Coordinate concurrency ramp-up for workers
7. Wait for all workers to finish
8. Write "complete" control object
9. Exit

Worker-runner:
1. System setup (rlimits, affinity)
2. Wait for "ready" control object
3. Read presigned URLs
4. Execute benchmarks based on control objects
5. Upload results
6. Write "worker-done" control object
7. Exit
```

### 4.4 Benchmarks Module (`benchmarks/`)

**Purpose**: Implement the four benchmark types.

#### 4.4.1 Latency Distribution (`latency.rs`)

**Cold Read**:
- Clear any caches (not possible with S3, but document)
- Perform N sequential reads (default: 1000)
- Record TTFB and total latency for each
- Build HDR histograms

**Warm Read**:
- Perform one read to warm caches
- Wait 1 second
- Perform N sequential reads (default: 1000)
- Record TTFB and total latency for each
- Build HDR histograms

**Statistical Considerations**:
- **Sample size**: For non-parametric methods (e.g., percentile estimation), 1000 samples provide reasonable confidence intervals for typical latency distributions
- **Rule of thumb**: For 95th percentile estimation with ±5% relative error at 95% confidence, need ~1000 samples (Wilcox, 2012)
- **Implementation**: Use HDR histogram with 3 significant digits, auto-resize

**Output**: JSON with histogram data (percentiles: 50th, 75th, 90th, 95th, 99th, 99.9th)

#### 4.4.2 Concurrency Ceiling (`concurrency.rs`)

**Objective**: Determine maximum useful concurrency before latency degradation.

**Approach**: Two modes
1. **Fixed levels**: Test predefined list (1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048)
2. **Adaptive search**:
   - Start at concurrency = 1
   - Double until p95 latency increases >20% from baseline
   - Binary search around degradation point
   - Finish when ceiling is identified within 10% precision

**Coordination**:
- Init-runner writes "concurrency-level-N" control objects
- All runners execute at same concurrency level
- Runners report back to init-runner via result objects
- Init-runner aggregates and decides next level

**Implementation**:
```rust
async fn concurrency_test(
    urls: Vec<PresignedUrl>,
    concurrency: usize,
    duration_secs: u64,
) -> ConcurrencyResult {
    // Spawn `concurrency` tasks
    // Each task loops for `duration_secs`, issuing range reads
    // Measure TTFB and total latency
    // Return aggregated histogram
}
```

**Output**: JSON with array of histograms, one per concurrency level

#### 4.4.3 Throughput Ceiling (`throughput.rs`)

**Objective**: Measure maximum aggregate throughput from a single object.

**Approach**:
- Use large range sizes (64 MB, 128 MB)
- Ramp up concurrency until throughput plateaus
- Measure bytes/sec and requests/sec
- Test multiple object sizes

**Implementation**:
```rust
async fn throughput_test(
    urls: Vec<PresignedUrl>,
    range_size: usize,
    max_concurrency: usize,
) -> ThroughputResult {
    // Gradually increase concurrency
    // For each level, measure throughput over 30 seconds
    // Stop when throughput increase < 5%
    // Return throughput curve
}
```

**Output**: JSON with throughput data per concurrency level

#### 4.4.4 Self-Check Mode (`self_check.rs`)

**Objective**: Validate that client NIC/CPU are not the bottleneck.

**Approaches**:
1. **Intra-AZ bandwidth test**:
   - Spin up two VMs in same AZ
   - Use iperf3 or similar to measure max bandwidth
   - Compare to observed S3 throughput

2. **TLS loop to /dev/zero**:
   - Set up local TLS server serving /dev/zero
   - Measure max throughput with same HTTP client
   - Compare to observed S3 throughput

**Implementation**:
```rust
async fn self_check_iperf() -> SelfCheckResult {
    // Spawn iperf server on init-runner
    // Workers connect and measure bandwidth
    // Return max observed bandwidth
}

async fn self_check_devzero() -> SelfCheckResult {
    // Spawn local TLS server serving /dev/zero
    // Use same HTTP client to read continuously
    // Return max throughput
}
```

**Output**: JSON with self-check results (bandwidth, latency)

### 4.5 HTTP Client Module (`http_client/`)

**Purpose**: Efficient HTTP client with TTFB measurement.

**Key Features**:
- HTTP/1.1 and HTTP/2 support with ALPN
- Connection pooling
- TLS with rustls
- Precise TTFB measurement

**Implementation Notes**:
```rust
// Use hyper with custom connector
use hyper::client::conn::http2;
use hyper_rustls::HttpsConnectorBuilder;
use rustls::ClientConfig;

pub struct BenchmarkClient {
    client: hyper::Client<HttpsConnector<HttpConnector>>,
}

impl BenchmarkClient {
    pub fn new() -> Self {
        let https = HttpsConnectorBuilder::new()
            .with_native_roots()
            .expect("no native roots")
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .build();

        let client = hyper::Client::builder()
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(256)
            .build(https);

        Self { client }
    }

    pub async fn get_range(
        &self,
        url: &str,
        range_start: u64,
        range_end: u64,
    ) -> Result<RangeReadResult> {
        let start = Instant::now();

        let req = Request::builder()
            .uri(url)
            .header("Range", format!("bytes={}-{}", range_start, range_end))
            .body(Body::empty())?;

        let mut resp = self.client.request(req).await?;

        // TTFB: time to first byte of response body
        let ttfb = start.elapsed();

        // Read full body
        let mut bytes_read = 0;
        while let Some(chunk) = resp.body_mut().data().await {
            bytes_read += chunk?.len();
        }

        let total_latency = start.elapsed();

        Ok(RangeReadResult {
            ttfb,
            total_latency,
            bytes_read,
        })
    }
}
```

**Presigned URLs** (`presign.rs`):
- Generate presigned URLs with 24-hour expiration
- Use AWS SDK S3 presigner or GCS signed URL API
- Pass URLs to runners via control objects

### 4.6 Metrics Module (`metrics/`)

**Purpose**: Collect and serialize benchmark metrics.

**Key Components**:

1. **HDR Histograms** (`histogram.rs`)
```rust
use hdrhistogram::Histogram;

pub struct LatencyHistogram {
    ttfb: Histogram<u64>,
    total: Histogram<u64>,
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self {
            // Track up to 1 minute with 3 significant digits
            ttfb: Histogram::new(3).unwrap(),
            total: Histogram::new(3).unwrap(),
        }
    }

    pub fn record(&mut self, ttfb_us: u64, total_us: u64) {
        self.ttfb.record(ttfb_us).unwrap();
        self.total.record(total_us).unwrap();
    }

    pub fn to_percentiles(&self) -> Percentiles {
        Percentiles {
            ttfb: PercentileData {
                p50: self.ttfb.value_at_quantile(0.5),
                p75: self.ttfb.value_at_quantile(0.75),
                p90: self.ttfb.value_at_quantile(0.9),
                p95: self.ttfb.value_at_quantile(0.95),
                p99: self.ttfb.value_at_quantile(0.99),
                p999: self.ttfb.value_at_quantile(0.999),
            },
            total: PercentileData {
                p50: self.total.value_at_quantile(0.5),
                p75: self.total.value_at_quantile(0.75),
                p90: self.total.value_at_quantile(0.9),
                p95: self.total.value_at_quantile(0.95),
                p99: self.total.value_at_quantile(0.99),
                p999: self.total.value_at_quantile(0.999),
            },
        }
    }
}
```

2. **JSON Output** (`output.rs`)
```rust
#[derive(Serialize)]
pub struct BenchmarkResults {
    pub timestamp: i64,
    pub region: String,
    pub object_size: u64,
    pub latency_cold: Option<LatencyResults>,
    pub latency_warm: Option<LatencyResults>,
    pub concurrency_ceiling: Option<ConcurrencyResults>,
    pub throughput_ceiling: Option<ThroughputResults>,
    pub self_check: Option<SelfCheckResults>,
}
```

### 4.7 Coordination Module (`coordination/`)

**Purpose**: Implement S3/GCS-based coordination between runners.

**Control Objects**:
- `_control/ready` - Init-runner signals test objects are ready
- `_control/concurrency-N` - Target concurrency level for next round
- `_control/worker-W-done` - Worker W has finished all benchmarks
- `_control/complete` - All benchmarks complete, orchestrator can collect results

**State Machine**:
```
Orchestrator:
  PROVISIONING -> DEPLOYING -> WAITING -> COLLECTING -> DONE

Init-runner:
  STARTING -> CREATING_OBJECTS -> BENCHMARKING -> COORDINATING -> DONE

Worker-runner:
  STARTING -> WAITING_READY -> BENCHMARKING -> DONE
```

**Implementation**:
```rust
pub async fn poll_for_object(
    bucket: &str,
    key: &str,
    timeout: Duration,
) -> Result<Option<Vec<u8>>> {
    let start = Instant::now();
    let mut backoff = Duration::from_millis(100);

    loop {
        if start.elapsed() > timeout {
            return Ok(None);
        }

        match get_object(bucket, key).await {
            Ok(data) => return Ok(Some(data)),
            Err(_) => tokio::time::sleep(backoff).await,
        }

        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
}

pub async fn write_control_object(
    bucket: &str,
    key: &str,
    data: &[u8],
) -> Result<()> {
    put_object(bucket, key, data).await
}
```

---

## 5. Implementation Phases

### Phase 1: Project Setup & CLI Skeleton (Week 1)

**Tasks**:
1. Initialize Cargo project with workspace structure
2. Add core dependencies to `Cargo.toml`
3. Implement `cli.rs` with full argument parsing
4. Implement `config.rs` with configuration structures
5. Create module skeleton (empty `mod.rs` files)
6. Set up basic logging with `tracing`
7. Implement mode dispatch in `main.rs`

**Deliverables**:
- Compiling binary that parses CLI args
- Help text and usage examples
- Basic logging infrastructure

**Testing**:
- Unit tests for CLI parsing
- Test default values and validation

### Phase 2: HTTP Client & Presigned URLs (Week 2)

**Tasks**:
1. Implement `http_client/client.rs` with hyper + rustls
2. Add ALPN support for HTTP/2
3. Implement connection pooling configuration
4. Implement TTFB measurement in `http_client/ttfb.rs`
5. Implement presigned URL generation for AWS S3 (`http_client/presign.rs`)
6. Add basic retry logic with exponential backoff

**Deliverables**:
- Working HTTP client that can make range reads
- Accurate TTFB measurement
- Presigned URL generation for S3

**Testing**:
- Unit tests for TTFB measurement accuracy
- Integration test against real S3 bucket
- Test HTTP/1.1 and HTTP/2 paths

### Phase 3: Basic Benchmarks (Week 3)

**Tasks**:
1. Implement `metrics/histogram.rs` with HDR histograms
2. Implement `benchmarks/latency.rs` (cold & warm)
3. Implement basic `benchmarks/throughput.rs`
4. Implement `metrics/output.rs` for JSON serialization
5. Add standalone mode for runner (no orchestrator)

**Deliverables**:
- Working latency benchmark
- Working throughput benchmark (single concurrency level)
- JSON output with histogram data

**Testing**:
- Test latency benchmark against S3
- Validate histogram accuracy
- Test JSON output format

### Phase 4: AWS Orchestrator (Week 4-5)

**Tasks**:
1. Implement `orchestrator/aws.rs` for EC2 provisioning
   - Launch instances with proper security groups
   - Configure IAM role for S3 access
   - Wait for instances to be ready
2. Implement `orchestrator/vm_scaler.rs` for auto-scaling
3. Implement `orchestrator/deploy.rs` for binary deployment
   - Upload binary to S3
   - Copy to VMs via user data or SSM
   - Launch runners with appropriate arguments
4. Implement `orchestrator/collect.rs` for result collection
   - Poll for completion signal
   - Download results from S3
   - Aggregate and save locally
5. Implement bucket creation and cleanup

**Deliverables**:
- Full orchestrator workflow for AWS
- Automated VM provisioning and deployment
- Result collection and aggregation

**Testing**:
- Integration test: full orchestrator -> runner -> collect cycle
- Test VM cleanup after failures
- Test result aggregation

### Phase 5: S3-Based Coordination (Week 6)

**Tasks**:
1. Implement `coordination/state.rs` with state machine
2. Implement `coordination/control_objects.rs` for S3 operations
3. Implement `coordination/polling.rs` with exponential backoff
4. Implement `runner/init.rs` with init-runner logic
   - Create test objects
   - Write "ready" control object
   - Coordinate concurrency levels
5. Implement `runner/worker.rs` with worker-runner logic
   - Poll for "ready" signal
   - Execute benchmarks
   - Write "done" control object
6. Implement `runner/system_setup.rs` for rlimits and CPU affinity

**Deliverables**:
- Working coordination protocol via S3
- Init-runner and worker-runner modes
- System tuning for high concurrency

**Testing**:
- Integration test: multiple runners coordinating
- Test coordination under simulated delays
- Test system setup (rlimits, affinity)

### Phase 6: Advanced Benchmarks (Week 7-8)

**Tasks**:
1. Implement adaptive concurrency search in `benchmarks/concurrency.rs`
   - Start at 1, double until degradation
   - Binary search around ceiling
   - Coordinated execution across runners
2. Implement fixed concurrency levels
3. Implement throughput ceiling with large ranges in `benchmarks/throughput.rs`
   - Test 64 MB, 128 MB ranges
   - Ramp up concurrency until plateau
   - Measure bytes/sec and requests/sec
4. Implement `benchmarks/self_check.rs`
   - Iperf-like intra-AZ bandwidth test
   - TLS loop to /dev/zero
5. Add coordination for concurrency ramp-up across multiple runners

**Deliverables**:
- Working adaptive concurrency ceiling benchmark
- Working throughput ceiling benchmark
- Working self-check mode

**Testing**:
- Test adaptive search algorithm
- Test throughput measurement accuracy
- Test self-check against known baseline

### Phase 7: GCS Support (Week 9)

**Tasks**:
1. Implement `cloud/provider.rs` trait for abstraction
2. Implement `cloud/aws_impl.rs` with existing AWS code
3. Implement `cloud/gcp_impl.rs` with GCS support
   - GCS presigned URLs
   - GCE VM provisioning
   - GCS bucket operations
4. Implement `orchestrator/gcp.rs` for GCE provisioning
5. Update CLI to support `--provider gcp`
6. Test GCS-specific features (signed URLs, different APIs)

**Deliverables**:
- Full GCS support
- GCE VM provisioning
- Cloud provider abstraction

**Testing**:
- Integration test against GCS
- Test GCE provisioning
- Test cross-provider API compatibility

### Phase 8: Testing, Error Handling & Documentation (Week 10)

**Tasks**:
1. Comprehensive error handling
   - Graceful degradation
   - Retry logic for transient failures
   - Cleanup on errors
2. Integration tests
   - End-to-end test with real S3/GCS
   - Test failure scenarios (VM failures, network issues)
   - Test large-scale runs (10+ VMs)
3. Documentation
   - Update README.md with usage examples
   - Document output JSON schema
   - Add troubleshooting guide
4. Performance optimization
   - Profile hot paths
   - Optimize memory usage
   - Tune HTTP client settings
5. Security review
   - Audit credential handling
   - Review IAM permissions
   - Check for data leaks

**Deliverables**:
- Comprehensive test suite
- Production-ready error handling
- Complete documentation
- Performance benchmarks

**Testing**:
- Stress test with 2048 concurrent connections
- Test against multiple S3 regions
- Test failure recovery scenarios

---

## 6. Technical Specifications

### 6.1 Default Configuration

```yaml
# Object Sizes
object_sizes:
  - 128 MB
  - 1 GB
  - 10 GB

# Range Read Sizes (for latency & concurrency)
range_sizes:
  - 64 KB
  - 128 KB
  - 1 MB
  - 8 MB

# Range Read Sizes (for throughput)
throughput_range_sizes:
  - 64 MB
  - 128 MB

# Latency Distribution
latency_samples: 1000  # Statistical validity for non-parametric methods
latency_cold_iterations: 1000
latency_warm_iterations: 1000

# Concurrency Ceiling
concurrency_levels:
  fixed: [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048]
  adaptive:
    start: 1
    max: 2048
    degradation_threshold: 0.20  # 20% increase in p95 latency
    binary_search_precision: 0.10  # Within 10%

# Throughput Ceiling
throughput_duration_per_level: 30  # seconds
throughput_plateau_threshold: 0.05  # Stop if increase < 5%

# VM Configuration
vm_instances:
  aws_default: c5n.large  # Enhanced networking, 3 Gbps
  gcp_default: n2-highcpu-4  # 10 Gbps egress
  auto_scale_ratio: 256  # Concurrent connections per VM

# System Tuning
system:
  rlimit_nofile: 65536
  cpu_affinity: true  # Pin threads to cores

# Coordination
coordination:
  poll_initial_backoff: 100  # ms
  poll_max_backoff: 1000  # ms
  poll_timeout: 600  # seconds (10 minutes)

# Self-Check
self_check:
  iperf_duration: 30  # seconds
  devzero_duration: 30  # seconds
  devzero_port: 8443
```

### 6.2 Sample Size Justification

**Problem**: Determine minimum sample size for latency distribution percentile estimation.

**Approach**: Non-parametric methods (percentile estimation without assuming distribution shape).

**Literature Review**:
- For percentile estimation, confidence interval width depends on sample size (Hahn & Meeker, 1991)
- For 95th percentile at 95% confidence with ±5% relative error: n ≥ 1000 (Wilcox, 2012)
- HDR histograms provide efficient storage and accurate percentile calculation (Gil Tene, 2013)

**Decision**: Default to 1000 samples for latency benchmarks.

**Configurable**: Users can increase for tighter confidence intervals or decrease for faster testing.

### 6.3 Instance Type Selection

**AWS**:
- **c5n.large**: 2 vCPUs, 5.25 GB RAM, up to 25 Gbps network (burst), 3 Gbps baseline
- Enhanced networking with ENA (Elastic Network Adapter)
- Cost-effective for high network throughput

**GCP**:
- **n2-highcpu-4**: 4 vCPUs, 4 GB RAM, 10 Gbps egress
- Tier 1 networking
- Good CPU for high concurrency

**Rationale**: Both instances provide sufficient network bandwidth to saturate S3/GCS throughput from a single object (~5-10 Gbps observed max in testing).

### 6.4 Concurrency Ceiling - Adaptive Algorithm

```
Algorithm: Adaptive Concurrency Ceiling Search

Input: presigned_urls, max_concurrency, degradation_threshold
Output: ceiling_concurrency

1. Establish baseline:
   - Run test at concurrency = 1
   - Record p95_baseline = p95 latency

2. Exponential search (doubling):
   - concurrency = 1
   - while concurrency < max_concurrency:
     - concurrency = concurrency * 2
     - Run test at concurrency
     - Record p95_current
     - if p95_current > p95_baseline * (1 + degradation_threshold):
       - degradation_point = concurrency
       - break
     - p95_baseline = p95_current  # Update rolling baseline

3. Binary search (refinement):
   - low = concurrency / 2
   - high = concurrency
   - while (high - low) / low > binary_search_precision:
     - mid = (low + high) / 2
     - Run test at mid
     - Record p95_mid
     - if p95_mid > p95_baseline * (1 + degradation_threshold):
       - high = mid
     - else:
       - low = mid
       - p95_baseline = p95_mid

4. Return ceiling_concurrency = low
```

**Example**:
- Baseline: concurrency=1, p95=10ms
- Doubling: 2 (9ms), 4 (10ms), 8 (11ms), 16 (12ms), 32 (15ms), 64 (25ms) <- 25ms > 10ms * 1.2, degradation!
- Binary search: between 32 and 64
  - Try 48: p95=18ms (OK)
  - Try 56: p95=22ms (OK)
  - Try 60: p95=24ms (OK)
  - Try 62: p95=25ms (degraded)
  - Ceiling: ~60

---

## 7. Coordination Protocol

### 7.1 Control Object Naming

```
Bucket: {test-bucket}
Prefix: _control/

Objects:
- _control/config.json           # Benchmark configuration (written by orchestrator)
- _control/ready                 # Signal that test objects are ready (init-runner)
- _control/presigned_urls.json   # Presigned URLs for test objects (init-runner)
- _control/concurrency-{N}       # Target concurrency level N (init-runner)
- _control/worker-{W}-done       # Worker W has finished (worker-runner)
- _control/complete              # All benchmarks complete (init-runner)
```

### 7.2 State Transitions

**Orchestrator**:
```
START
  -> Provision VMs
  -> Upload binary to S3
  -> Deploy binary to VMs
  -> Write _control/config.json
  -> Launch init-runner
  -> Launch worker-runners
  -> Poll for _control/complete
  -> Download results
  -> Terminate VMs
END
```

**Init-runner**:
```
START
  -> Read _control/config.json
  -> System setup (rlimits, affinity)
  -> Create test objects (128MB, 1GB, 10GB)
  -> Generate presigned URLs (24h expiration)
  -> Write _control/presigned_urls.json
  -> Write _control/ready
  -> Execute own benchmarks (latency, throughput, self-check)
  -> Upload own results to S3
  -> Coordinate concurrency ramp-up:
     FOR each concurrency level:
       -> Write _control/concurrency-{N}
       -> Wait for all workers to finish level
       -> Aggregate results
  -> Wait for all worker-*-done signals
  -> Write _control/complete
END
```

**Worker-runner**:
```
START
  -> Read _control/config.json
  -> System setup (rlimits, affinity)
  -> Poll for _control/ready
  -> Read _control/presigned_urls.json
  -> Execute benchmarks (latency, self-check)
  -> Upload partial results
  -> Concurrency ramp-up:
     LOOP:
       -> Poll for _control/concurrency-{N}
       -> If N == "done": break
       -> Execute concurrency test at level N
       -> Upload results for level N
       -> Signal completion
  -> Write _control/worker-{ID}-done
END
```

### 7.3 Fault Tolerance

**Scenarios**:
1. **Worker VM crashes**: Init-runner times out waiting for worker-done signal, continues without that worker
2. **Init-runner crashes**: Orchestrator times out, collects partial results, retries or fails
3. **Network partition**: Exponential backoff in polling handles transient issues
4. **S3 throttling**: Retry logic with exponential backoff and jitter

**Timeouts**:
- Poll for control object: 10 minutes
- Worker wait for ready: 15 minutes (allow time for object creation)
- Orchestrator wait for complete: 30 minutes

---

## 8. Data Schemas

### 8.1 Configuration Object (`_control/config.json`)

```json
{
  "version": "1.0",
  "benchmark_id": "bench-1234567890",
  "provider": "aws",
  "region": "us-east-1",
  "bucket": "storage-bench-test-bucket",
  "object_sizes": [134217728, 1073741824, 10737418240],
  "range_sizes": [65536, 131072, 1048576, 8388608],
  "throughput_range_sizes": [67108864, 134217728],
  "latency_samples": 1000,
  "concurrency_levels": {
    "mode": "adaptive",
    "fixed": [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048],
    "adaptive": {
      "start": 1,
      "max": 2048,
      "degradation_threshold": 0.20
    }
  },
  "self_check": true
}
```

### 8.2 Presigned URLs (`_control/presigned_urls.json`)

```json
{
  "objects": [
    {
      "size": 134217728,
      "key": "test-objects/object-128MB",
      "presigned_url": "https://s3.amazonaws.com/...",
      "expires_at": 1234567890
    },
    {
      "size": 1073741824,
      "key": "test-objects/object-1GB",
      "presigned_url": "https://s3.amazonaws.com/...",
      "expires_at": 1234567890
    },
    {
      "size": 10737418240,
      "key": "test-objects/object-10GB",
      "presigned_url": "https://s3.amazonaws.com/...",
      "expires_at": 1234567890
    }
  ]
}
```

### 8.3 Latency Results (`results-{runner-id}/latency-cold-{object-size}.json`)

```json
{
  "benchmark_type": "latency_distribution_cold",
  "timestamp": 1234567890,
  "runner_id": "init-runner",
  "region": "us-east-1",
  "object_size": 134217728,
  "range_size": 1048576,
  "sample_count": 1000,
  "ttfb": {
    "min_us": 5432,
    "max_us": 45123,
    "mean_us": 12345,
    "stddev_us": 3456,
    "p50_us": 11234,
    "p75_us": 13456,
    "p90_us": 16789,
    "p95_us": 19012,
    "p99_us": 28456,
    "p999_us": 42123
  },
  "total_latency": {
    "min_us": 15432,
    "max_us": 55123,
    "mean_us": 22345,
    "stddev_us": 4567,
    "p50_us": 21234,
    "p75_us": 23456,
    "p90_us": 26789,
    "p95_us": 29012,
    "p99_us": 38456,
    "p999_us": 52123
  },
  "errors": 0
}
```

### 8.4 Concurrency Results (`results-{runner-id}/concurrency-{level}.json`)

```json
{
  "benchmark_type": "concurrency_ceiling",
  "timestamp": 1234567890,
  "runner_id": "worker-1",
  "region": "us-east-1",
  "object_size": 134217728,
  "range_size": 1048576,
  "concurrency_level": 64,
  "duration_secs": 30,
  "total_requests": 12345,
  "successful_requests": 12340,
  "failed_requests": 5,
  "ttfb": {
    "min_us": 5432,
    "max_us": 145123,
    "mean_us": 42345,
    "stddev_us": 23456,
    "p50_us": 41234,
    "p75_us": 53456,
    "p90_us": 76789,
    "p95_us": 99012,
    "p99_us": 128456,
    "p999_us": 142123
  },
  "total_latency": {
    "min_us": 15432,
    "max_us": 155123,
    "mean_us": 52345,
    "stddev_us": 24567,
    "p50_us": 51234,
    "p75_us": 63456,
    "p90_us": 86789,
    "p95_us": 109012,
    "p99_us": 138456,
    "p999_us": 152123
  }
}
```

### 8.5 Throughput Results (`results-{runner-id}/throughput.json`)

```json
{
  "benchmark_type": "throughput_ceiling",
  "timestamp": 1234567890,
  "runner_id": "init-runner",
  "region": "us-east-1",
  "object_size": 1073741824,
  "range_size": 134217728,
  "measurements": [
    {
      "concurrency_level": 1,
      "duration_secs": 30,
      "total_bytes": 1073741824,
      "throughput_mbps": 286.0,
      "requests_per_sec": 2.15
    },
    {
      "concurrency_level": 2,
      "duration_secs": 30,
      "total_bytes": 2147483648,
      "throughput_mbps": 572.0,
      "requests_per_sec": 4.30
    },
    {
      "concurrency_level": 4,
      "duration_secs": 30,
      "total_bytes": 4026531840,
      "throughput_mbps": 1073.0,
      "requests_per_sec": 8.05
    },
    {
      "concurrency_level": 8,
      "duration_secs": 30,
      "total_bytes": 7516192768,
      "throughput_mbps": 2004.0,
      "requests_per_sec": 15.0
    }
  ],
  "ceiling_throughput_mbps": 2004.0,
  "ceiling_concurrency": 8
}
```

### 8.6 Self-Check Results (`results-{runner-id}/self-check.json`)

```json
{
  "benchmark_type": "self_check",
  "timestamp": 1234567890,
  "runner_id": "init-runner",
  "region": "us-east-1",
  "iperf": {
    "test_type": "intra_az_bandwidth",
    "duration_secs": 30,
    "throughput_mbps": 9500.0,
    "jitter_ms": 0.05,
    "packet_loss_percent": 0.0
  },
  "devzero_tls": {
    "test_type": "local_tls_loop",
    "duration_secs": 30,
    "throughput_mbps": 8200.0,
    "avg_latency_us": 150
  },
  "interpretation": {
    "client_bottlenecked": false,
    "reason": "Network throughput exceeds observed S3 throughput"
  }
}
```

---

## 9. Testing Strategy

### 9.1 Unit Tests

**Coverage**:
- CLI parsing and validation
- Configuration parsing
- HTTP client (TTFB measurement)
- Histogram recording and percentile calculation
- Control object parsing
- Presigned URL generation

**Tools**:
- `cargo test` for unit tests
- `mockall` for mocking AWS/GCP SDKs
- `wiremock` for HTTP client tests

### 9.2 Integration Tests

**Test Scenarios**:
1. **Orchestrator -> Runner -> Collect**: Full cycle with single VM
2. **Multi-runner coordination**: 3 VMs coordinating via S3
3. **Adaptive concurrency search**: Verify algorithm correctness
4. **Failure scenarios**: VM crash, network partition, S3 throttling
5. **Large-scale**: 10 VMs, 2048 concurrent connections

**Environment**:
- Use real AWS/GCP accounts (test environments)
- Automated cleanup after tests
- CI/CD integration (GitHub Actions)

### 9.3 End-to-End Tests

**Test Cases**:
1. **Full benchmark suite**: All benchmarks on 1GB object
2. **Cross-region**: Test S3 in us-east-1, us-west-2, eu-west-1
3. **GCS compatibility**: Full benchmark suite against GCS
4. **Performance validation**: Verify observed throughput matches expectations

**Manual Testing**:
- Test against multiple S3 regions
- Test with various object sizes
- Test with custom concurrency levels
- Validate statistical properties of distributions

---

## 10. Future Enhancements

### 10.1 Phase 2 Features

1. **Multi-object benchmarks**: Test multi-prefix scaling
2. **Write benchmarks**: PUT/POST latency and throughput
3. **MinIO support**: Local object storage testing
4. **Cross-region latency**: Multi-region read latency
5. **Cost estimation**: Estimate AWS/GCP costs for benchmarks
6. **Grafana integration**: Real-time monitoring during benchmarks
7. **CLI improvements**: Interactive mode, progress bars
8. **Automatic report generation**: HTML/PDF reports with charts
9. **Historical comparison**: Compare current run with previous runs
10. **Advanced analytics**: Outlier detection, anomaly detection

### 10.2 Performance Optimizations

1. **io_uring support**: For Linux, use io_uring for high-performance I/O
2. **DPDK/AF_XDP**: Bypass kernel network stack for extreme performance
3. **Custom TLS**: Optimize TLS handshake for repeated connections
4. **Zero-copy**: Use zero-copy techniques for large transfers

### 10.3 Usability Improvements

1. **Docker image**: Containerized version for easy deployment
2. **Terraform modules**: IaC for provisioning test infrastructure
3. **Web UI**: Browser-based interface for running benchmarks
4. **Slack/email notifications**: Alert when benchmarks complete
5. **Scheduled runs**: Cron-like scheduling for regular benchmarks

---

## Conclusion

This implementation plan provides a comprehensive roadmap for building `storage-bench`, a production-ready tool for benchmarking S3/GCS single-object performance. The plan is divided into 8 phases spanning approximately 10 weeks, with clear deliverables and testing criteria for each phase.

Key design decisions:
- **Single binary** with dual modes (orchestrator and runner)
- **S3/GCS-based coordination** for simplicity and reliability
- **Statistical rigor** with adequate sample sizes for non-parametric methods
- **Configurability** with sensible defaults for all parameters
- **Auto-scaling** VMs based on target concurrency
- **Self-check mode** to validate client-side performance

The implementation leverages modern Rust async/await, battle-tested HTTP libraries, and cloud-native patterns to deliver accurate, reproducible benchmarks at scale.
