# Releasing rSearch

## Versioning

One version for the whole workspace, bumped **only when cutting a
release** (major = breaking, minor = features, patch = fixes). Two places
must agree in the root `Cargo.toml`:

- `[workspace.package] version`
- the `version = "…"` on each `rsearch-*` entry in
  `[workspace.dependencies]` (crates.io requires internal path deps to
  carry a registry version)

## Pre-flight

```bash
cargo check --workspace          # clean, no warnings
cargo test --workspace
./scripts/ci.sh                  # fmt + cargo deny (FIPS bans) gate
./tests/cluster/run-document-mode-test.sh    # document mode, single fs-backed node
./tests/cluster/run-cluster-test.sh          # S3/MinIO topology
./tests/cluster/run-replicated-test.sh       # replicated backend, process-level
./tests/cluster/run-ha-compose-test.sh       # replicated backend, containers
```

Release builds of the FIPS module require CMake, Go, and a C toolchain.
Since aws-lc-fips-sys 0.14 (aws-lc-rs 1.18), GCC 15 works; on older
lockfiles the 0.13.x delocator rejects newer GCC — build with
`CC=clang CXX=clang++` there.

`tests/cluster/run-ha-compose-test.sh` runs `docker compose down -v` on
the `rsearch-ha` project — never run it on a machine whose live cluster
uses that project name (it wipes the data volumes); use a throwaway host
or rename the project first.

## Publish (dependency order)

`cargo publish` verifies each crate against crates.io, so dependents can
only be published after their dependencies are live. `rsearch-bench` is
`publish = false` and stays internal.

```bash
cargo publish -p rsearch-common
cargo publish -p rsearch-storage
cargo publish -p rsearch-index
cargo publish -p rsearch-metastore
cargo publish -p rsearch-ingest
cargo publish -p rsearch-search
cargo publish -p rsearch-server      # installs the `rsearch` binary
```

The metastore is embedded (`rsearch-metastore`: openraft + redb); a
`cargo install rsearch-server` binary needs no database or migration
tooling. Metastore value formats are versioned inside the crate — a
format change must ship its upgrade code and a test for it.

## After publishing

```bash
git tag -a v<version> -m "rSearch v<version>"
git push origin v<version>
```

Then create the GitHub release from the tag with the changelog highlights.

Publishing the release as stable triggers `.github/workflows/discord-release.yml`,
which posts the changes since the previous stable release to Discord.
Pre-releases aren't announced. The webhook is the `DISCORD_RELEASE_WEBHOOK`
repo secret; to re-announce a release, run the workflow manually with its tag.
