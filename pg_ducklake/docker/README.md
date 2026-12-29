# pg_ducklake Docker Image

This image extends the official Postgres image with the `pg_ducklake`
extension pre-installed and initialized in the default database.

## Local build

```bash
pg_ducklake/docker/docker-build.sh
```

Environment variables:

- `POSTGRES_VERSION` (default: `18`)
- `REPO` (default: `pgducklake/pgducklake`)
- `PUSH=1` to push instead of loading locally

The build context is the repo root (the image compiles the duckdb
submodule); see `docker-bake.hcl` and `Dockerfile`.

## Usage

Use the image like the official Postgres image:

```bash
docker run -d -e POSTGRES_PASSWORD=duckdb pgducklake/pgducklake:18-main
```

## Memory

Give the container a memory limit. The DuckDB worker of each database sizes
its memory limit from the container's limit and `shared_buffers`
(`ducklake.worker_memory_limit`, see `docs/settings.md`), spills to the data
volume beyond it, and logs both when it starts. Protect the postmaster from
the OOM killer the way PostgreSQL documents it, by lowering its score and
letting it reset the score of its child processes:

```bash
docker run -d -e POSTGRES_PASSWORD=duckdb \
  --memory=8g --shm-size=1g \
  --oom-score-adj=-900 -e PG_OOM_ADJUST_FILE=/proc/self/oom_score_adj \
  pgducklake/pgducklake:18-main
```

The image does not set `PG_OOM_ADJUST_FILE` itself: without
`--oom-score-adj` it changes nothing, and under Kubernetes it would undo the
lowered score a Guaranteed pod gives every process. There, set the memory
request equal to the limit instead.
