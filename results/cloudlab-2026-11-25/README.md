# CloudLab run, 25 November 2026

Strong scaling, weak scaling and Go vs PySpark for WordCount and Inverted
Index (docs/benchmarks.md), and the client benchmark on the same cluster.
80 job runs and 2,008 client measurements, none failed. Times in the logs are
UTC.

## Setup

* CloudLab Utah, experiment from `profile.py` at commit `9e581e5`, 4 `xl170`
  nodes (Intel Xeon E5-2640 v4, 10 cores / 20 threads, 64 GB): `node0` runs
  the HDFS NameNode, the Spark master and the Spark Connect server; `node1` to
  `node3` each run a DataNode and a Spark worker with one 20-core executor
  (47 GB).
* Spark 4.0.5, HDFS 3.4.3 (replication 2, 128 MiB blocks), the Go client of
  `go.mod`, `pyspark-client` 4.0.5. Sizes in HDFS and `spark-defaults.conf`
  in `results/cluster-info.txt`.

## What ran

1. The profile with `datasets` = `base`: setup, cluster check, `classics-60`
   and `sample-2000` (1,998 books, 777 MiB) loaded and checked, PySpark
   baseline installed by `startup.sh` in 25 min 35 s (`startup.log`).
2. `scripts/data/weak_datasets.sh 6`: `weak-n` is 6n copies of `sample-2000`,
   4.7 GiB per worker, 38 part files per worker for 20 task slots
   (docs/datasets-and-hdfs.md). All three checked with `verify -copies`
   (`results/weak.log`).
3. `scripts/bench/run_benchmarks.sh`: 4 repetitions, 51 min each
   (`results/bench.log`).
4. `SPARK_REMOTE=sc://10.10.1.1:15002 scripts/bench/run_clientbench.sh` on
   `node0` (`results/clientbench.log`).

## Results

Tables: `summary.md` (medians of 4 runs) and `summary.csv` (also mean,
standard deviation, minimum and maximum). Figures in `plots/`.

**Go and PySpark take the same time.** The medians differ by at most 1%
(PySpark / Go between 1.00 and 1.01) in all 10 configurations.

**Strong scaling** (`weak-3`, 14.3 GiB, Go; PySpark is within 0.02):

| job | 1 worker | 2 workers | 3 workers | speedup on 3 | efficiency |
| --- | --- | --- | --- | --- | --- |
| WordCount | 133.5 s | 70.0 s | 48.6 s | 2.75 | 0.92 |
| Inverted Index | 446.2 s | 233.5 s | 160.9 s | 2.77 | 0.92 |

**Weak scaling** (`weak-n` on n workers, Go):

| job | 1 worker | 2 workers | 3 workers | efficiency on 3 |
| --- | --- | --- | --- | --- |
| WordCount | 46.2 s | 45.3 s | 48.6 s | 0.95 |
| Inverted Index | 152.4 s | 156.0 s | 160.9 s | 0.95 |

**Throughput** (input size in `results/weak.log` / median time, Go; PySpark
is within 1.5%):

| job | `weak-3` on 1 | on 2 | on 3 | `weak-1` on 1 | `weak-2` on 2 |
| --- | --- | --- | --- | --- | --- |
| WordCount (MiB/s) | 110 | 210 | 302 | 105 | 215 |
| Inverted Index (MiB/s) | 33 | 63 | 91 | 32 | 62 |

The standard deviation of every configuration is below 5% of its mean. The
first run after the workers change is slower whichever client it is: on
`weak-3` with 3 workers by 3.5 to 4.5 s for WordCount and 4 to 7 s for
Inverted Index; the order of the clients alternates, so the medians are not
affected.

**Client overhead** (`client-summary.md`, `client-summary.csv`,
`plots/client-overhead.png`), medians in ms, client and server on `node0`:

| case | Go | PySpark | PySpark / Go |
| --- | --- | --- | --- |
| new process to first result | 56 | 629 | 11.2 |
| connect and first query | 48 | 452 | 9.4 |
| `SELECT 1` on an open session | 20.1 | 27.4 | 1.4 |
| 1,000,000 rows as rows | 964 | 3,213 | 3.3 |
| 1,000,000 rows as Arrow | 138 | 229 | 1.7 |

The client benchmark started right after the job benchmark had restarted
Spark Connect, so the first three Go processes took 1.0 to 3.5 s; this shows
in the 95th percentile of `process` and `connect`, not in the medians.

For jobs of 45 s and more the client does not matter. The Go client is faster
to start, per query and when results come back to the client.

## Files

| file | content |
| --- | --- |
| `results/runs.jsonl`, `results/runs.env.txt` | one JSON line per job run (label `workers=<n> rep=<r>`); node, Spark version and commit |
| `results/client.jsonl`, `results/client.env.txt` | one JSON line per client measurement; node and versions |
| `results/bench.log`, `results/clientbench.log`, `results/weak.log`, `startup.log` | logs |
| `results/cluster-info.txt` | sizes in HDFS and `spark-defaults.conf` |
| `summary.md`, `summary.csv` | `scripts/bench/summarize.py results/runs.jsonl --csv summary.csv` |
| `client-summary.md`, `client-summary.csv` | `scripts/bench/summarize_client.py results/client.jsonl --csv client-summary.csv` |
| `plots/` | `scripts/bench/plot.py results/runs.jsonl --out plots` and `--client results/client.jsonl` |
