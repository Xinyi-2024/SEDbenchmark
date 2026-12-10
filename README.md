# SEDbenchmark

Benchmark of a relational (PostgreSQL), a document (MongoDB) and a graph
database (Neo4j) on software evolution data. The workloads are derived from
analysis tasks in Mining Software Repositories (MSR) papers and run on the
SmartSHARK dataset. The repository contains the scripts for sampling, loading,
query latency and storage measurement used in the master thesis
*Benchmarking Database Models for Software Evolution Data* (TU/e).

## Contents

| File | Purpose |
|---|---|
| `commits_check.py` | Counts commits per project in SmartSHARK, writes `project_commit_counts.json` |
| `stratified_sampling.py` | Builds the nested tiers S, M, L, F, writes `sampling_record.json` |
| `load_mdb.py`, `load_pg.py`, `load_neo.py` | Load a tier from SmartSHARK into MongoDB, PostgreSQL or Neo4j and measure loading time |
| `query_mdb.py`, `query_pg.py`, `query_neo.py` | Run the workloads and measure query latency |
| `storage_mdb.py`, `storage_pg.py`, `storage_neo.py` | Measure data and index size on disk |
| `project_commit_counts.json` | Commit count of every SmartSHARK project |
| `sampling_record.json` | Projects of each tier (seed 42), read by the load scripts |

## Environment

The experiments were run on Ubuntu Server 22.04 with:

- PostgreSQL 16.14
- MongoDB 8.0.26 (WiredTiger)
- Neo4j 5.26.27 Community Edition (5.23 or later is required by `query_neo.py`)
- Python 3.10, PyMongo 4.17, psycopg 3.3, Neo4j Python driver 6.2

```
pip install -r requirements.txt
```

## Data

The source data is the full version of the
[SmartSHARK MongoDB Release 2.2](https://smartshark.github.io/dbreleases/).
Restore the dump into a MongoDB database named `smartshark_2_2`. This database
is only read by the scripts.

## Configuration

Passwords are read from environment variables:

| Variable | Used by | Default |
|---|---|---|
| `MONGO_URI` | `load_mdb.py`, `load_pg.py` | `mongodb://localhost:27017` |
| `TARGET_MONGO_URI` | `load_mdb.py` | same as `MONGO_URI` |
| `PG_HOST`, `PG_PORT`, `PG_USER` | `load_pg.py` | `localhost`, `5432`, `postgres` |
| `PG_PASSWORD` | `load_pg.py`, `query_pg.py`, `storage_pg.py` | none |
| `NEO4J_PASSWORD` | `load_neo.py`, `query_neo.py`, `storage_neo.py` | none |

```
export PG_PASSWORD='...'
export NEO4J_PASSWORD='...'
```

## Running the benchmark

### 1. Sampling (optional)

`project_commit_counts.json` and `sampling_record.json` are included, so this
step is only needed to reproduce the sampling.

```
python commits_check.py
python stratified_sampling.py
```

### 2. Loading

Each load script reads the projects of one tier from `sampling_record.json`
and writes the timings of each loading phase to a JSON file.

```
python load_mdb.py --tier S     # database benchmark_mongo_s, etl_timings_mongo.json
python load_pg.py  --tier S     # database benchmark_pg_s,    etl_timings_pg.json
python load_neo.py --tier S     # default Neo4j database,     etl_timings.json
```

`load_mdb.py` and `load_pg.py` drop and recreate the target database first.
`load_neo.py` does not clear the database, so start each tier from an empty
Neo4j database (Community Edition has a single user database).

Use `--tier M`, `--tier L` or `--tier F` for the other tiers and `--help` for
further options.

### 3. Query latency

Each workload is run 2 times as warm-up and 30 times measured. Results are
written to `results/<system>_raw_results.csv` and
`results/<system>_summary_results.csv`.

```
python query_mdb.py --db benchmark_mongo_s
python query_pg.py  --db benchmark_pg_s --port 5432
python query_neo.py
```

`query_pg.py` uses port 15432 by default (SSH tunnel); pass `--port 5432` for a
local server. Run a subset with `--workloads w01,w18`.

The scripts choose the workload parameters (project, reference date, start
commit of the ancestor traversal) from the loaded data and print them at
start-up. Check that the three systems print the same values.

### 4. Storage

```
python storage_mdb.py --db benchmark_mongo_s
python storage_pg.py  --db benchmark_pg_s
python storage_neo.py --db-path /var/lib/neo4j/data/databases/neo4j
```

`storage_neo.py` reads the store files directly and must run on the machine
that hosts Neo4j. Results are written to `results/<system>_storage_report.csv`.

## Workload IDs

The scripts use the IDs of an earlier workload list. The mapping to the
numbering in the thesis (W1 to W25) is:

| Thesis | Script | Workload |
|---|---|---|
| W1 | w01 | Monthly activity for a set of repositories, side by side |
| W2 | w02 | Distinct files per extension by year of first appearance |
| W3 | w03 | Intervals between modifications of pom.xml files |
| W4 | w05 | Commits and contributors before and after a reference date |
| W5 | w07 | Developer pairs who changed the same file |
| W6 | w39 | Contributors whose first commit is after a reference date |
| W7 | w09 | Monthly activity per repository |
| W8 | w11 | Per-repository commits, contributors and changed files |
| W9 | w13 | Changes per file and month, top 100 files |
| W10 | w17 | Open PRs with changes-requested reviews |
| W11 | w18 | Ancestors of a commit, up to depth 50 |
| W12 | w19 | Commits joined with the issues they reference |
| W13 | w20 | Full-text search for security terms in PRs |
| W14 | w21 | First response per PR |
| W15 | w24 | Time to first review and to approval |
| W16 | w25 | Monthly activity status per repository |
| W17 | w26 | Activity stream per repository, month and type |
| W18 | w27 | Commits per author and top-decile share |
| W19 | w28 | Issue comments, events and participants, locked vs. non-locked |
| W20 | w29 | Repositories with files under given path prefixes |
| W21 | w31 | Top-N contributors per repository |
| W22 | w33 | PageRank over projects linked by shared contributors |
| W23 | w34 | Top-5 contributors per repository |
| W24 | w36 | Contributors without commits, per repository |
| W25 | w37 | Commit hashes shared by several repositories |
