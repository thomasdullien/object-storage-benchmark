 S3-compatible object storage benchmark tool
 ===========================================

 This repository contains a command-line tool to benchmark various S3-like
 storage systems in several ways.

 The tool currently measures the following aspects of the storage system:

  1) What is the latency distribution of reading from a single cold / warm 
     object in terms of time-to-first-byte?
  2) How many concurrent range reads can be served from a single object?
     When do the latencies start to change / degrade?
     This measures the partition ceiling for concurrent range reads.
  3) What is the throughput ceiling from a single object?

The tool supports AWS S3 (allowing the user to specify a specific S3 regional
endpoint) and Google Cloud Storage (allowing the user to specify a specific GCS
regional endpoint).

Local object storage systems such as MinIO will be supported in the future,
but a mechanism to spin up more machines close to the MinIO cluster is needed.

The tool performs the following operations:
  1) Write the test object into a test bucket on S3/GCS.
  2) Spin up VMs close to the regional endpoint.
  3) Wait until they are up.
  4) Copy itself to the endpoint VMs.
  5) Run itself with various parameters on the endpoint VMs to perform the
     benchmarks ("--runner" flag).
  6) Collect the results on the local machine and output them.

Prerequisites
=============

This tool assumes that you have the "aws", "gsutil" and "gcloud" command-line
tools installed and configured with appropriate credentials to access S3/GCS.

Data output format
==================
The output are a set of JSON files in a specified output directory. The file-
name contains the UNIX timestamp of when the benchmark was started as well as
the regional endpoint used.

The files that are created are:
  - latency-distribution-cold.json
  - latency-distribution-warm.json
  - concurrency-ceiling.json
  - throughput-ceiling.json

The concurrency ceiling is a series of distributions, one per concurrency
level tested. 

---

## 3. Key Design Choices

- **Rust** throughout (safety + performance).
- **AWS SDK for Rust** (EC2, SSM, STS for caller identity; S3 only for optional presign step).
- **HTTP stack**: `hyper` + `h2` + `rustls` (H1.1 & H2 support, ALPN).
- **Async runtime**: `tokio` with bounded task/semaphore control.
- **Histograms**: `hdrhistogram` crate for TTFB and total-latency distributions.
- **Presigned URLs** for the measured GETs (avoid SDK signing in hot path).
- **Pin CPU affinity** and set `RLIMIT_NOFILE` on Runner to support high concurrency.
- **Self-check mode** (iperf-like intra-AZ test or /dev/zero TLS loop) to detect client-side NIC/CPU ceilings.

---

## 4. CLI & Workflows

### Orchestrator CLI



