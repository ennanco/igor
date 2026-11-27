# Cargo Installation Check

The pre-M15 installation check covers the accepted M14 snapshot:
`426392a802642dc30a517a950fc2224adcc5774c` (`igor-cli` / binary `igor` 0.1.0).

## Reproduce

On Linux with Rust 1.97.1, Git and a native C build toolchain:

```bash
root=$(mktemp -d)
cargo +1.97.1 install \
  --git https://github.com/ennanco/igor.git \
  --rev 426392a802642dc30a517a950fc2224adcc5774c \
  --locked --root "$root/install" --target-dir "$root/target" \
  igor-cli
bash tests/install-smoke.sh "$root/install/bin/igor"
```

The smoke script is run from a checkout containing this file; end users can
instead follow the manual [quick start](../README.md#quick-start). The temporary
installation and build directory remain available for inspection after this
command. Remove only that disposable directory when finished.

The script creates a private temporary Git project and redirects HOME and XDG
configuration/state/data/cache/runtime paths, clears ambient Igor path overrides
and avoids user Git configuration/templates. It does not install or change user
services. It removes its own temporary project/state after success; on failure
it stops the daemons it started and prints the evidence directory, including
daemon logs and readiness errors. It needs Bash, Git and standard GNU/Linux
utilities (`timeout` included), with no Python or jq requirement.

Checks performed against the installed executable:

1. Version, project initialization and configuration validation.
2. Worker startup against a new SQLite database, including embedded migrations.
3. Registration of a committed, shared CPU-only project (one thread, 64 MiB,
   30-second job timeout, zero GPUs).
4. Successful execution with the worker alone and no metric extractor or agents.
5. Job wait success, expected stdout marker and readable event history.
6. Supervisor startup without notification credentials; both daemons healthy.
7. Database integrity, foreign keys and schema version 23.
8. Shutdown of the smoke daemons and cleanup of their disposable state.

CI also installs the exact committed checkout through Cargo's Git source using
a local `file://` URL, then runs the same script. This checks future committed
snapshots without requiring PR commits to be reachable on the public remote.

## Observed Evidence

On 2026-11-05, installation from the public HTTPS URL at the revision above
completed with Cargo/rustc 1.97.1 on the Linux development host. A fresh release
target directory compiled the application and dependencies in 3m 21s. The
existing Cargo registry/cache and installed compiler were available; HOME was
not replaced for the build. `pkg-config --modversion sqlite3` found no system
SQLite development package, and compilation succeeded with bundled SQLite.

The installed-binary smoke passed with fresh HOME/XDG state. Its job and first
attempt both reached `succeeded`, stdout contained `igor-install-ok`, both
daemons answered health checks, and database integrity/foreign keys/schema 23
passed. Earlier script runs exposed two harness mistakes (the config subcommand
is `check`, and readiness must not use a project-scoped job list before project
registration); both were corrected before the successful run.

The CI-style local-Git installation command was also executed against the same
revision, and the final smoke script (including Git-environment isolation) passed
with that installed binary. It also passed with invalid ambient `IGOR_CONFIG`,
`IGOR_DATABASE`, `IGOR_STATE_DIR` and `IGOR_RUNTIME_DIR` overrides, confirming
that the check uses its private state. The hosted workflow itself has not yet
run with these changes.

This is an isolated installation/build/state check on the existing Linux host,
not a clean-OS/VM qualification. Real systemd/Docker integration, packaged
release binaries, crates.io publication and clean-machine release checks remain
in M17. No scientific datasets or existing deployments are involved.
