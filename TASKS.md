# Igor Implementation Tasks

This checklist turns [`DESIGN.md`](DESIGN.md) into ordered, verifiable work.
Tasks are arranged by dependency rather than by document section. Each milestone
must finish its acceptance checks before work starts on a dependent milestone.

## Working Rules

- Keep Sleep_CNN's current queue and services untouched until legacy job `#63`
  and its curator actions have finished.
- Build and test Igor entirely in this repository with disposable databases,
  processes, containers, units, and project fixtures.
- Prefer the smallest implementation that satisfies the current milestone.
- Do not add deferred features from `DESIGN.md` to the MVP.
- Add every SQLite change through a numbered migration.
- Add tests with each behavior rather than postponing tests to the end.
- Run formatting, Clippy, and relevant tests before completing a milestone.
- Record material design changes in `DESIGN.md` before implementing them.
- Never use a real research dataset or active GPU experiment in automated tests.

## Delivery Map

| Release | Milestones | Usable outcome |
|---|---|---|
| `v0.1` | 0-6 | Persistent generic process queue with CLI and recovery |
| `v0.2` | 7-10 | Docker, GPU scheduling, systemd, supervisor, Telegram |
| `v0.3` | 11-14 | Families, metrics, retention, and Markdown reports |
| `v0.4` | 15-16 | Ephemeral coding agents and assisted family repair |
| `v1.0` | 17-18 | Hardening, release packaging, and Sleep_CNN migration |

## Milestone 0: Repository Foundation

### Tasks

- [x] `M0.01` Initialize a Git repository using `main` as the initial branch.
- [x] `M0.02` Create the root Cargo workspace.
- [x] `M0.03` Create `igor-core` as a library crate.
- [x] `M0.04` Create `igor-daemon` as a library and binary crate.
- [x] `M0.05` Create `igor-cli` with the `igor` binary.
- [x] `M0.06` Add a pinned stable toolchain compatible with Rust `1.97.1`.
- [x] `M0.07` Add workspace-wide package metadata and dependency versions.
- [x] `M0.08` Add `LICENSE-MIT` and `LICENSE-APACHE`.
- [x] `M0.09` Add a concise `README.md` with project status and scope.
- [x] `M0.10` Add `.gitignore` entries for Cargo, local state, fixtures, logs,
  temporary worktrees, generated reports, and editor artifacts.
- [x] `M0.11` Configure workspace Rust lints without suppressing warnings.
- [x] `M0.12` Add a basic tracing initialization shared by both binaries.
- [x] `M0.13` Add a CI workflow for format, Clippy, tests, and documentation.
- [x] `M0.14` Add a contribution command documenting the local quality gates.

### Acceptance

- [x] `A0.01` `cargo fmt --check` succeeds.
- [x] `A0.02` `cargo clippy --workspace --all-targets -- -D warnings` succeeds.
- [x] `A0.03` `cargo test --workspace` succeeds.
- [x] `A0.04` `cargo run -p igor-cli -- --version` prints the workspace version.
- [x] `A0.05` CI runs the same checks on a clean checkout.

## Milestone 1: Core Contracts And State Machines

Dependencies: milestone 0.

### Tasks

- [x] `M1.01` Define strongly typed identifiers for projects, families,
  generations, jobs, attempts, events, actions, deliveries, recoveries,
  reports, resources, and agent sessions.
- [x] `M1.02` Define the project model and versioned project configuration.
- [x] `M1.03` Define a command specification containing program, argument vector,
  working directory, shell policy, and environment policy.
- [x] `M1.04` Define direct-process and Docker executor specifications without
  implementing either executor.
- [x] `M1.05` Define resource requests with unrestricted CPU and memory defaults.
- [x] `M1.06` Define `exclusive-host`, exclusive GPU, and named-resource modes.
- [x] `M1.07` Define job and immutable attempt specifications.
- [x] `M1.08` Define family membership, seeds, and generation identity.
- [x] `M1.09` Define job, attempt, action, delivery, recovery, report, and cleanup
  state enums.
- [x] `M1.10` Define valid state transitions as domain operations.
- [x] `M1.11` Define event kinds and versioned event payloads.
- [x] `M1.12` Define retry policies for attempts, actions, and deliveries.
- [x] `M1.13` Define the no-timeout default and optional explicit timeout.
- [x] `M1.14` Define artifact roles and retention decisions.
- [x] `M1.15` Define structured error categories and stable public error codes.
- [x] `M1.16` Add Serde round-trip tests for every persisted contract.
- [x] `M1.17` Add transition-table tests covering every legal and illegal state
  change.
- [x] `M1.18` Add compatibility tests that reject unsupported config and payload
  versions with actionable errors.

### Acceptance

- [x] `A1.01` Domain types do not depend on Clap, SQLx, systemd, or terminal
  presentation.
- [x] `A1.02` A job and attempt specification can round-trip through JSON without
  changing argument boundaries or defaults.
- [x] `A1.03` CPU, memory, and timeout are unrestricted when omitted.
- [x] `A1.04` Invalid state transitions fail before reaching persistence.

## Milestone 2: Configuration And XDG Paths

Dependencies: milestone 1.

### Tasks

- [x] `M2.01` Implement XDG config, state, runtime, log, worktree, and report
  path discovery.
- [x] `M2.02` Implement deterministic fallback paths when XDG variables are
  absent.
- [x] `M2.03` Define the global `config.toml` schema and defaults.
- [x] `M2.04` Define the project `.igor/project.toml` schema and defaults.
- [x] `M2.05` Discover `.igor/project.toml` from the current directory toward
  its parents when no project path is explicit.
- [x] `M2.06` Implement precedence for CLI options, `IGOR_*` variables, selected
  config file, and built-in defaults.
- [x] `M2.07` Resolve relative project paths against the configuration file that
  declares them.
- [x] `M2.08` Validate that artifact and cleanup roots cannot escape declared
  project locations.
- [x] `M2.09` Implement `igor init [PATH]` without overwriting existing files
  unless `--force` is explicit.
- [x] `M2.10` Implement `igor config path`.
- [x] `M2.11` Implement `igor config show` with secret redaction.
- [x] `M2.12` Implement `igor config check`.
- [x] `M2.13` Add fixtures for valid, minimal, complete, and invalid configs.
- [x] `M2.14` Generate an example global config and example project config.

### Acceptance

- [x] `A2.01` Tests run under disposable XDG directories without touching the
  user's real configuration.
- [x] `A2.02` A minimal config produces unrestricted compute and no timeout.
- [x] `A2.03` Invalid paths, versions, and enum values report their exact config
  location.
- [x] `A2.04` Secret values never appear in `config show` or validation errors.
- [x] `A2.05` `igor init` creates portable project configuration while all
  runtime state remains under XDG paths.

## Milestone 3: SQLite Schema Versioning And Repositories

Dependencies: milestones 1-2.

### Tasks

- [x] `M3.01` Add SQLx with SQLite, compile-time migration support, and its
  checksummed `_sqlx_migrations` ledger.
- [x] `M3.02` Create migration `0001` for `projects`, `families`, `generations`,
  `jobs`, and `attempts`.
- [x] `M3.03` Create migration `0002` for `events`, `resources`, and
  `resource_leases`.
- [x] `M3.04` Create migration `0003` for `actions`, `metrics`, `artifacts`,
  `deliveries`, `recoveries`, `report_runs`, and `agent_sessions`.
- [x] `M3.05` Add state constraints and foreign keys to all tables.
- [x] `M3.06` Add indexes for queue ordering, attempt lookup, event streams,
  leases, pending actions, and pending deliveries.
- [x] `M3.07` Enable WAL, foreign keys, and a bounded busy timeout on every
  writable connection.
- [x] `M3.08` Implement transactional migration startup.
- [x] `M3.09` Implement project repository operations.
- [x] `M3.10` Implement family and generation repository operations.
- [x] `M3.11` Implement job and attempt repository operations.
- [x] `M3.12` Implement append-only event repository operations.
- [x] `M3.13` Implement action and delivery transactional claims.
- [x] `M3.14` Implement resource and lease repository operations.
- [x] `M3.15` Ensure each lifecycle transition and its event are committed in one
  transaction.
- [x] `M3.16` Implement database integrity checking.
- [x] `M3.17` Implement consistent backup through SQLite's backup API.
- [x] `M3.18` Add concurrent-claim and busy-database integration tests.
- [x] `M3.19` Add migration tests from an empty database and versioned fixtures.
- [x] `M3.20` Add tests proving foreign-key enforcement on every connection.

### Acceptance

- [x] `A3.01` Two claimers cannot acquire the same job, action, delivery, or
  resource lease.
- [x] `A3.02` A failed transaction leaves neither a state change nor a partial
  event.
- [x] `A3.03` A backup taken while writes occur passes integrity checks.
- [x] `A3.04` Every schema change is represented by a migration.

## Milestone 4: Local Protocol And Daemon Skeleton

Dependencies: milestone 3.

### Tasks

- [x] `M4.01` Define a versioned request and response protocol for the Unix
   socket.
- [x] `M4.02` Define stable protocol errors and client exit-code mapping.
- [x] `M4.03` Implement socket creation under `$XDG_RUNTIME_DIR/igor`.
- [x] `M4.04` Restrict the socket to the current user.
- [x] `M4.05` Reject incompatible protocol versions.
- [x] `M4.06` Implement worker startup, shutdown, and signal handling.
- [x] `M4.07` Implement supervisor startup, shutdown, and signal handling.
- [x] `M4.08` Implement health, version, and database-status requests.
- [x] `M4.09` Implement a reusable CLI client.
- [x] `M4.10` Implement `igor daemon health`.
- [x] `M4.11` Implement `igor daemon status`.
- [x] `M4.12` Add graceful cleanup of stale socket files after verified dead
   owners.
- [x] `M4.13` Add integration tests with disposable worker and supervisor
   processes.

### Acceptance

- [x] `A4.01` An unprivileged second user cannot use the socket.
- [x] `A4.02` Abrupt daemon termination does not prevent a clean restart.
- [x] `A4.03` CLI errors distinguish unavailable daemon, protocol mismatch, and
   invalid request.

## Milestone 5: Submission And Inspection CLI

Dependencies: milestone 4.

### Tasks

- [x] `M5.01` Implement `igor project add PATH`.
- [x] `M5.02` Implement `igor project list`.
- [x] `M5.03` Implement generic `igor submit -- PROGRAM ARG...`.
- [x] `M5.04` Implement explicit `igor submit --shell COMMAND`.
- [x] `M5.05` Implement `igor submit --file job.toml`.
- [x] `M5.06` Resolve and freeze the effective job specification at submission.
- [x] `M5.07` Capture Git repository identity, branch, revision, and dirty state.
- [x] `M5.08` Hash declared scientific configurations and immutable inputs.
- [x] `M5.09` Require explicit policy when submitting a dirty Git worktree.
- [x] `M5.10` Implement priority and human-readable job names.
- [x] `M5.11` Implement `igor list`.
- [x] `M5.12` Implement `igor show JOB_ID`.
- [x] `M5.13` Implement `igor events JOB_ID`.
- [x] `M5.14` Implement `igor wait JOB_ID`.
- [x] `M5.15` Add `--json` to every read command.
- [x] `M5.16` Add CLI tests for spaces, empty arguments, Unicode, and arguments
  beginning with `-`.
- [x] `M5.17` Add tests proving direct submission never invokes a shell.
- [x] `M5.18` Implement reversible `igor project remove [PATH]` without deleting
  project files or history and reject projects with queued or running jobs.

### Acceptance

- [x] `A5.01` Python, Julia, Rust, and shell examples serialize to the same
  language-neutral job contract.
- [x] `A5.02` Attempt specifications remain unchanged when project config or Git
  HEAD changes after submission.
- [x] `A5.03` Human and JSON output expose the same state and identifiers.

## Milestone 6: Direct Process Worker

Dependencies: milestone 5.

### Implementation Phases

Resume during the week of 2026-09-14. Implement, review, validate, and commit
each phase separately before starting the next one.

- **Phase 1: basic execution.** Complete `M6.01-M6.10`, `M6.19`, and the basic
  success, failure, and output fixtures from `M6.20`. The result must execute
  queued direct-process jobs and persist terminal state and logs.
- **Phase 2: operator commands.** Complete `M6.11-M6.15` and the signal, child
  process, large-output, and binary-output fixtures from `M6.20`. The result
  must support cancellation, retry, and log reading/following.
- **Phase 3: restart hardening.** Complete `M6.16-M6.18`, `M6.21`, and all M6
  acceptance checks. The result must safely reconcile processes after worker
  restart and complete the usable `v0.1` process queue.

### Tasks

- [x] `M6.01` Implement atomic priority and FIFO job selection.
- [x] `M6.02` Claim and transition the immutable pending attempt created during
  submission before launching a process.
- [x] `M6.03` Implement the direct-process executor with argument vectors.
- [x] `M6.04` Launch attempts in dedicated process groups.
- [x] `M6.05` Implement minimal environment inheritance and explicit additions
  and removals.
- [x] `M6.06` Strip Igor, Telegram, agent, and unrelated secret variables from
  child environments.
- [x] `M6.07` Capture stdout and stderr into attempt-specific logs.
- [x] `M6.08` Stream logs without blocking process supervision.
- [x] `M6.09` Persist PID, process start identity, start time, and heartbeat.
- [x] `M6.10` Record normal exit, nonzero exit, and terminating signal.
- [x] `M6.11` Implement manual cancellation with `SIGTERM` and configurable
  grace period before `SIGKILL`.
- [x] `M6.12` Implement `igor cancel JOB_ID`.
- [x] `M6.13` Implement `igor retry JOB_ID` without deleting prior attempts.
- [x] `M6.14` Implement `igor logs JOB_ID`.
- [x] `M6.15` Implement `igor logs --follow JOB_ID`.
- [x] `M6.16` Reconcile running attempts after worker restart.
- [x] `M6.17` Detect PID reuse before reattaching to a process.
- [x] `M6.18` Classify unrecoverable missing processes as `lost`.
- [x] `M6.19` Ensure no timeout is applied unless explicitly configured.
- [x] `M6.20` Add process fixtures for success, failure, sleep, signal handling,
  large output, binary output, and child processes.
- [x] `M6.21` Add restart and cancellation integration tests.

### Acceptance

- [x] `A6.01` A command can run longer than a test-configured observation period
  without being killed when timeout is absent.
- [x] `A6.02` Worker restart preserves or correctly classifies the active
  attempt.
- [x] `A6.03` Cancellation terminates the complete process group.
- [x] `A6.04` A retry creates a new attempt and preserves the failed one.
- [x] `A6.05` This milestone forms the first usable `v0.1` process queue.

## Milestone 7: Resource Scheduling

Dependencies: milestone 6.

### Tasks

- [x] `M7.01` Discover host CPU count and total memory for diagnostics only.
- [x] `M7.02` Discover NVIDIA GPUs when available without making NVIDIA a core
  requirement.
- [x] `M7.03` Register host, GPU, and named resources in SQLite.
- [x] `M7.04` Implement `exclusive-host` as the default for unknown jobs.
- [x] `M7.05` Implement exclusive allocation of a specific GPU.
- [x] `M7.06` Set the assigned device in `CUDA_VISIBLE_DEVICES` for direct jobs.
- [x] `M7.07` Implement named exclusive resources.
- [x] `M7.08` Implement lease heartbeats and expiry reconciliation.
- [x] `M7.09` Reserve all required resources atomically before creating a running
  attempt.
- [x] `M7.10` Release leases on every terminal transition and failed launch.
- [x] `M7.11` Implement priority aging without reordering equal effective
  priorities unpredictably.
- [x] `M7.12` Implement `igor resources` and JSON output.
- [x] `M7.13` Add simulated multi-GPU and named-resource tests.
- [x] `M7.14` Add tests proving CPU and memory discovery does not impose limits.

### Acceptance

- [x] `A7.01` Two exclusive-host jobs never run concurrently.
- [x] `A7.02` Two jobs never receive the same exclusive GPU lease.
- [x] `A7.03` A job can use all host CPU and memory by default.
- [x] `A7.04` Stale leases recover without allowing two live owners.

## Milestone 8: Docker Executor

Dependencies: milestones 6-7.

### Tasks

- [x] `M8.01` Detect the Docker CLI and daemon only when a Docker job requires it;
  process-only startup must not fail when Docker is absent.
- [x] `M8.02` Validate non-empty image references and canonical `sha256` digests,
  resolve availability according to the frozen pull policy, inspect the resolved
  image, and reject a configured digest mismatch before container creation.
- [x] `M8.03` Build `docker create`, `start`, `wait`, `logs`, `stop`, `kill`,
  `inspect`, and `rm` invocations as program plus argument vectors without shell
  parsing.
- [x] `M8.04` Validate structured read-only and read-write mounts, preserve paths
  containing spaces, reject duplicate targets, and enforce the mount policy
  frozen in `DESIGN.md`.
- [x] `M8.05` Preserve image-declared environment defaults and add only the frozen
  attempt's explicit `environment.set` values; never forward ambient Telegram,
  coding-agent, cloud, SSH, or Git credentials from the host.
- [x] `M8.06` Translate the GPUs already assigned by the M7 scheduler into an
  exact Docker device request; never use an all-GPU shortcut.
- [x] `M8.07` Generate deterministic container names and labels containing Igor's
  project, job, attempt, and optional generation IDs.
- [x] `M8.08` Run `docker create`, persist the returned container ID atomically,
  then run `docker start`; never mark the attempt running before both durable
  identity and successful start are established.
- [x] `M8.09` Stream stdout and stderr into Igor log files, obtain the authoritative
  exit status from Docker, and persist the final attempt and job outcome.
- [x] `M8.10` On cancellation, run `docker stop` with the configured grace period,
  escalate to `docker kill` when necessary, then inspect and persist the terminal
  result before cleanup, and classify cancellation distinctly from application
  failure.
- [x] `M8.11` Recover first by persisted container ID. Use exact Igor labels only
  when no durable ID exists, accept exactly one match, and treat zero or multiple
  matches as explicit recovery outcomes rather than starting a replacement.
- [x] `M8.12` Classify CLI unavailable, daemon unavailable, image missing, digest
  mismatch, create/start failure, OOM, application nonzero exit, and lost
  container without collapsing them into one launch error.
- [x] `M8.13` Remove disposable containers only after logs and final status are
  durable; make repeated cleanup and already-missing containers successful.
- [x] `M8.14` Unit-test validation and every command-planning branch without a
  Docker daemon, including spaces, mounts, environment filtering, labels,
  digest mismatch, and concrete GPU arguments.
- [x] `M8.15` Add opt-in disposable CPU-container tests for success, nonzero exit,
  log capture, cancellation, worker restart, digest checking, and idempotent
  removal; skip with an explicit reason when Docker is unavailable.
- [x] `M8.P2.01` Add a numbered migration for one durable container record per
  attempt, with container ID, name, image identity, lifecycle timestamps, and
  last observed status; preserve upgrade coverage from every existing fixture.
- [x] `M8.P2.02` Add repository operations that create, read, and advance
  container records to running only through valid attempt and claim transitions.
- [x] `M8.P2.03` If persistence fails after creation, remove the unowned container
  best-effort and leave the attempt in a durable failed state with the original
  error recorded; retained labels must make failed cleanup discoverable.
- [x] `M8.P3.01` Keep job claims and M7 resource leases alive throughout create,
  execution, log capture, and finalization, releasing them in the same terminal
  transaction used by direct execution.
- [x] `M8.P4.01` Reattach supervision to running containers, finalize exited
  containers from inspect data, and classify missing containers without
  releasing a live container's GPU or named-resource leases.
- [x] `M8.P4.02` Add crash-boundary tests for created-not-started,
  started-not-marked-running, running, exited-not-finalized, and
  finalized-not-removed containers.
- [x] `M8.P5.01` Re-run process-only suites on a path with no Docker CLI to prove
  Docker remains optional.
- [x] `M8.P5.02` Update `README.md`, `DESIGN.md`, example configuration, and
  operator diagnostics with image, mount, environment, GPU, recovery, cleanup,
  and opt-in test behavior.
- [x] `M8.P5.03` Complete a security-focused review, run `A8.01-A8.04`, and pass
  format, Clippy, full workspace tests, opt-in Docker tests where available, and
  rustdoc.

### Acceptance

- [x] `A8.01` Docker remains optional for process-only installations.
- [x] `A8.02` A daemon restart can recover a live container.
- [x] `A8.03` Docker jobs cannot inherit Telegram or coding-agent credentials.
- [x] `A8.04` A configured image digest is checked before launch.

## Milestone 9: systemd Installation And Runtime Integration

Dependencies: milestones 6-8.

### Tasks

- [x] `M9.01` Design worker and supervisor user units without project paths.
- [x] `M9.02` Generate units using the installed binary and XDG locations.
- [x] `M9.03` Configure deliberate restart and shutdown behavior.
- [x] `M9.04` Give supervisor background work low CPU and I/O priority without
  limiting experiment resources.
- [x] `M9.05` Implement `igor service install --user`.
- [x] `M9.06` Implement install flags `--enable` and `--start`.
- [x] `M9.07` Implement `igor service enable [--now]`.
- [x] `M9.08` Implement `igor service disable [--now]`.
- [x] `M9.09` Implement service start, stop, and restart.
- [x] `M9.10` Implement `igor service status`.
- [x] `M9.11` Implement `igor service logs`.
- [x] `M9.12` Implement `igor service uninstall --user` with explicit
  confirmation.
- [x] `M9.13` Ensure service commands never invoke `sudo` implicitly.
- [x] `M9.14` Validate generated units with `systemd-analyze --user verify`.
- [x] `M9.15` Add unit snapshot tests and opt-in live user-systemd tests.
- [x] `M9.16` Evaluate transient user units for direct attempts and implement
  them if recovery is more reliable than process groups.
  Live user-systemd testing confirms process groups survive worker restart, but
  their exit status becomes unobservable after reattachment. A `systemd-run
  --user` probe showed that a normal successful transient unit is immediately
  unloaded (`LoadState=not-found`), whereas `--remain-after-exit` retains
  `ExecMainStatus` and `InvocationID` until the unit is stopped. Persist unit
  identity before launch, reconcile completion and cancellation by that
  identity, and verify cleanup/restart boundaries before closing this task.
  The opt-in live worker test covers success, nonzero exit, signal termination,
  worker restart, cancellation, timeout, logs, resource release, and
  retained-unit cleanup.
  A fake-manager test also verifies that an ambiguous status remains owned
  across restart without launching a replacement unit.
- [x] `M9.17` Preserve the process-group backend as a portable fallback.
- [x] `M9.18` Implement conservative `igor uninstall` as user-service removal
  while preserving the binary, configuration, database, logs, and history.

### Acceptance

- [x] `A9.01` A fresh user can install, enable, start, inspect, disable, and
  uninstall both services using only `igor` commands.
- [x] `A9.02` Unit installation is idempotent.
- [x] `A9.03` Restarting Igor services does not cancel a recoverable active
  attempt.

## Milestone 10: Supervisor Actions And Telegram

Dependencies: milestones 3-4 and 9.

### Tasks

- [x] `M10.01` Implement supervisor action discovery and transactional claims.
- [x] `M10.02` Implement action leases, heartbeat, retries, and recovery.
- [x] `M10.03` Implement bounded exponential backoff utilities.
- [x] `M10.04` Create terminal job notifications transactionally with attempt
  finalization.
- [x] `M10.05` Implement Telegram configuration outside project files.
- [x] `M10.06` Implement Telegram setup and credential validation.
- [x] `M10.07` Implement `igor notify test`.
- [x] `M10.08` Implement persistent delivery claims and retry scheduling.
- [x] `M10.09` Redact bot tokens from URLs, errors, logs, and diagnostics.
- [x] `M10.10` Include useful status, duration, family progress, and available
  metrics before technical paths.
- [x] `M10.11` Document at-least-once delivery and possible duplicates.
- [x] `M10.12` Ensure supervisor failure cannot block worker scheduling.
- [x] `M10.13` Add mocked network, rate-limit, timeout, duplicate, and restart
  tests.

### Acceptance

- [x] `A10.01` An unavailable Telegram endpoint does not delay the next job.
- [x] `A10.02` Delivery resumes after supervisor restart.
- [x] `A10.03` No stored error or child environment contains the Telegram token.
- [x] `A10.04` This milestone completes the daily-operation `v0.2` baseline.

## Milestone 11: Families, Generations, And Comparable Seeds

Dependencies: milestones 3, 5, and 7.

Status: M11.01–M11.13 and A11.01–A11.03 accepted. M14 acceptance closes A11.03
with a real five-seed CLI/worker/extractor/report workflow across three generations.
Metric/report consumers use the current generation and generation-scoped
comparable selection; partial or failed replacements never fall back to history.

### Tasks

- [x] `M11.01` Define the versioned `family.toml` format.
- [x] `M11.02` Represent required members and seed-specific argument or config
  substitutions without shell templates.
- [x] `M11.03` Freeze one Git revision and protocol identity per generation.
- [x] `M11.04` Validate that every member uses the same generation invariants.
- [x] `M11.05` Implement `igor family submit --file family.toml`.
- [x] `M11.06` Insert the family, generation, jobs, and initial events in one
  transaction.
- [x] `M11.07` Implement `igor family show FAMILY_ID`.
- [x] `M11.08` Report pending, running, failed, succeeded, and superseded member
  counts.
- [x] `M11.09` Define when a generation is complete and comparable.
- [x] `M11.10` Prevent aggregation across revisions or generation IDs.
- [x] `M11.11` Permit transient retries within the same generation.
- [x] `M11.12` Implement superseding a generation without deleting its database
  history.
- [x] `M11.13` Add tests for complete, partial, failed, repaired, and mixed
  generation scenarios.

### Acceptance

- [x] `A11.01` Five configured seeds run against one immutable generation.
- [x] `A11.02` A mixed-revision family cannot be marked comparable.
- [x] `A11.03` Superseded attempts are never selected for the current aggregate.

## Milestone 12: Metrics And Artifact Publication

Dependencies: milestones 10-11.

### Tasks

- [x] `M12.01` Publish the versioned metric-result JSON Schema.
- [x] `M12.02` Define project extractor configuration as program and arguments.
- [x] `M12.03` Run the extractor as an independent supervisor action.
- [x] `M12.04` Provide only declared attempt paths and metadata to the extractor.
- [x] `M12.05` Validate extractor JSON and schema version.
- [x] `M12.06` Store the original structured result.
- [x] `M12.07` Index scalar metrics without assuming scientific names.
- [x] `M12.08` Store selection split, metric, value, and checkpoint metadata.
- [x] `M12.09` Register artifact path, role, size, digest, and publication state.
- [x] `M12.10` Stage outputs in attempt-specific directories.
- [x] `M12.11` Publish declared successful artifacts atomically.
- [x] `M12.12` Ensure extractor failure does not change experiment success.
- [x] `M12.13` Implement `igor metrics JOB_ID` and JSON output.
- [x] `M12.14` Add fixture extractors in Python, Julia-compatible shell output,
  and native test binaries.
- [x] `M12.15` Add malformed, missing, duplicate, non-finite, and unsupported
  schema tests.

### Acceptance

- [x] `A12.01` Igor processes project metrics without knowing their names.
- [x] `A12.02` Repeating extraction is idempotent.
- [x] `A12.03` Partial outputs cannot be mistaken for published artifacts.
- [x] `A12.04` Telegram can include indexed metrics after extraction succeeds.

## Milestone 13: Retention, Storage, And Garbage Collection

Dependencies: milestone 12.

Status: accepted (M13.01–M13.16 and A13.01–A13.03 complete).

### Tasks

- [x] `M13.01` Implement retention policy parsing and effective defaults.
- [x] `M13.02` Track running, failed, published, retained, superseded, and
  removed artifact states.
- [x] `M13.03` Preserve failed files until required diagnosis finishes.
- [x] `M13.04` Preserve only the configured failed-log tail in SQLite.
- [x] `M13.05` Delete failed large artifacts after diagnosis by default.
- [x] `M13.06` Delete repair worktrees after their required records and patches
  are durable.
- [x] `M13.07` Keep superseded artifacts until a replacement generation
  succeeds.
- [x] `M13.08` Delete superseded artifacts after successful replacement by
  default.
- [x] `M13.09` Compress successful logs according to policy.
- [x] `M13.10` Never delete outside registered attempt or artifact roots.
- [x] `M13.11` Implement idempotent cleanup actions and tombstone metadata.
- [x] `M13.12` Implement `igor storage status`.
- [x] `M13.13` Implement `igor gc --dry-run`.
- [x] `M13.14` Implement confirmed `igor gc` and `igor gc --failed`.
- [x] `M13.15` Add race tests for diagnosis, publication, replacement, and
  cleanup.
- [x] `M13.16` Add path traversal and symlink escape tests.

### Acceptance

- [x] `A13.01` A failed attempt leaves concise history but no large disposable
  files after diagnosis.
  - Full failed-log retirement is implemented with frozen policy, durable stream
    identities, diagnosis/tail/consumer barriers, GC and supervisor maintenance,
    and chunked binary tail reads. Fresh worker-private namespace ownership is
    durable before launch; bounded leaf manifests, frozen keep policy, fixed GC
    consent and idempotent replay preserve legacy/preexisting/external bytes.
    Combined real-process acceptance verifies binary tail CLI reads and removal
    of full logs/disposable output with zero registered artifacts, retaining
    keep-pattern, checkout and external files.
    Review regressions cover ordinary dot/tmp/gzip outputs, protected-prefix
    progress, bounded namespace overflow, snapshot-bound metadata-only discovery
    closure and worker-only GC reaching namespace 33 after draining the first 32.
- [x] `A13.02` Dry-run output exactly predicts cleanup effects.
  - Saved read-only plans match independently observed path/byte effects and
    per-subject outcomes across all six operations, including retained decisions,
    gzip publication phases and metadata-only namespace closure. Changed consent
    defers the fixed worklist without authorizing newly eligible files.
    CLI acceptance verifies project/global isolation, failed-only filters,
    human/JSON truncation, decline/EOF and mixed/unsafe-only partial reporting.
- [x] `A13.03` Cleanup interruption can be retried safely.
  - Exact fault seams followed by database reopen cover all six operations,
    reserved/partial/published gzip phases and metadata-only namespace closure.
    Replay preserves committed identities, binary logs, selected scope and Git
    refs with one tombstone/event per subject. Expired maintenance claims resume
    the same idempotent action under a fresh lease and reject stale claims.
    Worker-only CLI recovery verifies SIGKILL after a faulted GC request,
    durable prepared evidence, restart and completion without duplicates.

## Milestone 14: Deterministic Markdown Reports

Dependencies: milestones 11-13.

Reports are opt-in: execution must work without an extractor, report generator,
coding agent or Telegram. Omitted report configuration is disabled; the default
generator, when enabled, is deterministic. Explicit existing project choices
remain respected.

### Tasks

- [x] `M14.01` Build a normalized report context for one family generation.
- [x] `M14.02` Include jobs, attempts, metrics, Git identity, configurations,
  repairs, artifacts, and tool versions.
- [x] `M14.03` Exclude superseded generations from primary aggregates.
- [x] `M14.04` Implement a deterministic Markdown renderer as the reliable
  baseline.
- [x] `M14.05` Write reports to a staging file and publish with atomic rename.
- [x] `M14.06` Implement the default generated `RESULTS.md` mode.
- [x] `M14.07` Implement the `family-completed` report action trigger.
- [x] `M14.08` Do not generate a final report for an incomplete generation.
- [x] `M14.09` Implement `igor report generate FAMILY_ID`.
- [x] `M14.10` Implement `igor report retry FAMILY_ID`.
- [x] `M14.11` Persist report context and output hashes.
- [x] `M14.12` Add golden report tests for complete, failed, repaired, and
  superseded families.
- [x] `M14.13` Add atomic-publication failure tests.

M14.01–M14.03 expose a read-only, versioned context through
`FamilyGenerationRepository::report_context`. Current generation selection,
M11 comparability validation, attempts and evidence share one SQLite snapshot.
Primary metric series use only each current seed's latest successful attempt;
pending extraction leaves the context provisional, while no extractor or a
terminal extraction failure is an explicit supported outcome. Earlier
generations and repairs are labelled history, and unrecorded tool versions stay
unknown. Tests cover read-only stability under an independent writer, numeric
seed ordering, retries, other families, supersession and damaged identities.
A11.03's end-to-end publication requirement is closed by M14 acceptance below.

M14.04 exposes the pure `render_report_markdown` baseline: fixed GFM sections,
canonical evidence, deterministic ordering and explicit provisional/history
labels. It preserves extractor selection/per-class data, escapes project text
and encodes published artifact links; unknown versions remain explicit. Seven
renderer tests and integration with real read-only contexts verify byte stability
and isolation. Generated-file ownership and CLI actions follow in M14.06–M14.11;
the full golden scenarios remain M14.12.

M14.05 exposes `stage_report` and `StagedReport::publish`: private sibling staging,
file/directory sync, an advisory directory lock for competing publishers,
destination/staging identity and hash revalidation, and one atomic rename.
Fourteen tests cover partial-write/rename failures, the post-rename unsynced
outcome, concurrent writers/readers, external changes and unsafe paths. Drop
cleans only the still-owned temporary. The primitive requires an existing output
parent and explicit caller authorization. M14.13 expands failure coverage after
action/bookkeeping integration.

M14.06 implements `stage_generated_report` for the opt-in deterministic default
mode. Missing outputs are created; existing files require an exact v1 claim bound
to project/output and an unchanged body checksum. Handwritten files, bare renderer
markers, edited generated reports and copied/unknown/malformed claims are
preserved without staging. Ownership is authorized on the same descriptor and
metadata snapshot used by the publisher. Ten mode tests plus an authorization
race test exercise the policy, with publication/renderer regressions passing.
Live generation/action validation and CLI acceptance remain in the next tasks.

M14.07 adds bounded supervisor discovery of durable current-generation completion
and a writer-first transactional enqueue. One `generate_report` intent per
trigger/family/generation freezes the report policy and records its pending event
atomically. Restart/backfill, opt-in, independent writers, supersession, project
identity and paging across 65 families are tested. Configuration loading rejects
foreign roots, symlink/nonregular entries and static FIFOs. Seven persistence
tests and the daemon suite pass, including real worker-only completion followed
by supervisor startup/restart. This step produces the durable intent consumed by
the M14.08 report executor.

M14.08 executes kind-specific report claims with a live publication gate. Pending
extraction/incomplete generations and busy outputs defer without consuming
retries; supersession, disabled/changed policy or project registration cancel
obsolete intents. Staging/full hashes and nonblocking flock occur outside the
writer, then the claim, frozen spec and serialized-context SHA are revalidated
under the writer before rename. Publication is task-owned against client
cancellation; SQL preparation precedes rename and post-rename uncertainty is
reconciled rather than terminally failed. Ten persistence tests, six publication
unit tests and daemon end-to-end coverage pass, alongside the complete core
(214 persistence) and daemon suites. CLI commands and durable report-run hash
history remain M14.10–M14.11; final golden/crash acceptance remains M14.12–M14.13.

M14.09 adds `igor report generate FAMILY_ID [--json]`, a worker-only enqueue RPC
and scoped receipt with request/action identity, frozen generation, output and
state. New requests require enabled reports and a current comparable registered
family. Manual UUIDs distinguish fresh invocations from replay: the same UUID
acknowledges the original request without changing policy or retry budget; a new
UUID creates a fresh manual intent. The supervisor applies the existing live
publication gate. Six persistence tests plus CLI/protocol/client validation cover
scope, replay, collisions, errors, worker-only acceptance and actual publication.
The complete workspace all-features serial suite passes (220 persistence).
Protocol v21, SQLite v22; old action specs default to automatic origin.

M14.10 adds `igor report retry FAMILY_ID [--json]`. It requeues the latest
original request of the current comparable generation only if failed, preserving
action/spec/key/origin and renewing the operational budget. One immutable event
records the prior error/count and retry UUID; same-UUID replay cannot reset twice.
Original enqueue-event order prevents fallback to older failures or clock/UUID
ordering mistakes. Eight persistence tests and real CLI/protocol/scope tests cover
concurrency, rollback, replay/reopen, stale generation, protected files and actual
publication without experiment reruns. Workspace all-features serial tests pass
(228 persistence), with strict Clippy, format and docs. Protocol v22, SQLite v22.

M14.11 adds SQLite v23 durable report-run evidence. Context JSON/SHA and frozen
scope/spec commit before staging; full expected file hash/size and prior-output
fence commit before rename. Published acknowledgement, action and events commit
together after sync. Evidence is immutable/write-once; read-only history APIs
verify context checksums. Reclaimed runs resume or resolve prior intents, confirm
matching visible output without an inode rewrite and cancel recovery over
different newer bytes. Failed/retried and superseded histories remain distinct;
legacy provenance stays unknown. Nine ledger tests and the complete workspace
all-features serial suite pass (237 persistence), with strict Clippy/format/docs.
Protocol remains v22. Golden/failure coverage and milestone acceptance follow below.

M14.12 adds four reviewed full-Markdown format-v1 snapshots under
`crates/igor-core/tests/report/golden`: complete, failed/provisional, repaired
with failed-attempt history, and superseded with separate generation/repair
history. Fixed identities/paths, JSON round trips and collection permutations
must preserve every byte. Independent semantic assertions cover current-only
primary series, provisional failures, repair scope/fencing, escaped project text
and retained/removed artifact links. Normal tests never update snapshots; an
explicit ignored regeneration helper is documented for reviewed format changes.
The renderer suite passes (11 tests; one ignored maintenance helper), along with
strict workspace Clippy, format and diff-check. SQLite v23/protocol v22 unchanged.
M14.13 and A14.01–A14.04/A11.03 are completed below.

M14.13 adds integrated rename/sync failure tests for both first publication and
replacement of an acknowledged report. Failure before rename preserves bytes/
inode and rolls back action/run success; terminal retry preserves failed evidence.
Post-rename sync failure and repeated sync failure during exact-file reconciliation
remain uncertain without premature ACK or supersession. An isolated child is
SIGKILLed after staging, immediately before rename, and after rename before sync/
commit; reopening/reclaim resumes the same run, confirms matching output without
rewriting, emits one success per action/run and preserves orphan temporaries.
Faults are instance-local and compiled only with cfg(test). Three parent tests
cover seven scenario combinations; the child entry is ignored outside its parent.
Independent review and the complete workspace all-features serial suite pass
(237 persistence; core unit tests 26 passed/one child ignored), with strict Clippy,
format, docs and diff-check. SQLite v23/protocol v22 unchanged. All 13 tasks are
implemented; A14.01–A14.04/A11.03 are accepted below.

### Acceptance

- [x] `A14.01` The same normalized context produces stable Markdown.
- [x] `A14.02` Handwritten project files are not modified by the default mode.
- [x] `A14.03` A failed report action cannot damage the previous report.
- [x] `A14.04` Milestones 11-14 complete the non-agent `v0.3` workflow.

Hito 14 accepted (13 tasks, four acceptances), also closing A11.03. Evidence:

- A14.01: renderer/golden tests compare complete Markdown bytes, JSON round trips,
  collection permutations and non-mutation of the source context.
- A14.02: generated-file tests preserve manuscripts, unknown claims and manual
  edits without staging; daemon/CLI tests exhaust report retries while preserving
  handwritten output and successful experiment outcomes.
- A14.03: integrated rename/sync and real SIGKILL tests preserve the old file before
  rename, retain a complete identifiable output after an uncertain rename, and
  reconcile without duplicate ACK/history or rewriting a matching inode. SQL/event/
  COMMIT failures, stale leases and newer human/generated output are covered too.
- A14.04/A11.03: `tests/report/acceptance.rs` runs a disposable five-seed process
  family through three committed revisions. Worker-only success leaves extraction
  pending; starting the supervisor publishes indexed metrics, verified models and
  manual/automatic reports. A partial/failed second generation and frozen failed
  retry cannot select the earlier aggregate or retire its copies. A third revision
  reruns every seed, waits for extraction after supervisor restart and publishes
  only scores 301–305, with current attempt IDs and an unchanged scientific digest.
  Old scores/attempts remain historical, five old published copies are retired with
  metadata preserved, and the old report ledger/context survives unchanged except
  supersession. Storage/GC preview/logs remain usable; scientific inputs, manual
  notes, prompt and project configuration are byte-identical; exactly 16 attempts
  account for 15 jobs and one explicit failed retry, without report-induced reruns.

The complete workspace all-features serial suite, strict workspace Clippy,
format, docs and diff-check pass. Cargo/binary stays 0.1.0, SQLite v23/protocol v22;
this closes the v0.3 roadmap scope, not a packaged release. Agent generators remain
M15 and assisted repair M16. See `crates/igor-cli/tests/report/README.md` for the
acceptance map and focused commands.

## Milestone 15: OpenCode And Pi Report Generators

Dependencies: milestone 14.

### Tasks

- [x] `M15.01` Define a coding-agent adapter interface around external
  processes and structured results.
- [x] `M15.02` Load a versioned project report prompt.
- [x] `M15.03` Build an isolated report-context directory.
- [x] `M15.04` Ensure the context excludes secrets and unrelated project files.
- [x] `M15.05` Implement Pi print-mode invocation with `--no-session`.
- [x] `M15.06` Implement OpenCode server/API session creation and prompting.
- [x] `M15.07` Title OpenCode sessions with stable `igor:<action>:<id>` IDs.
- [x] `M15.08` Delete OpenCode sessions after success and failure.
- [x] `M15.09` Persist unfinished session cleanup before invoking OpenCode.
- [x] `M15.10` Clean stale Igor OpenCode sessions after supervisor restart.
- [x] `M15.11` Implement the OpenCode CLI fallback with JSON session-ID parsing.
- [x] `M15.12` Capture agent output without exposing the final report path for
  direct modification.
- [x] `M15.13` Validate agent-produced Markdown before atomic publication.
- [x] `M15.14` Persist provider, model, prompt, context, and output hashes.
- [x] `M15.15` Implement generator selection in project configuration.
- [x] `M15.16` Implement `--generator deterministic|opencode|pi`.
- [x] `M15.17` Add `igor agents sessions` and cleanup commands.
- [x] `M15.18` Add fake-agent contract tests and opt-in real-agent smoke tests.

M15.01 defines the in-memory `CodingAgentAdapter`/`AgentSessionRecorder` boundary
in core, using boxed Send futures and caller-owned session recording independent
of the generation result. Requests contain action/run identity, context directory,
frozen prompt and optional model-service identity; no database or final report
path is supplied. API adapters must record IDs before prompting; CLI adapters at
the first structured ID event. Cleanup is independent/idempotent, and Pi cannot
construct a saved-session handle. Unknown model/version stays unknown; typed
process/protocol/cancellation failures and payload-safe Debug are provided.
Seven fake-adapter/identity tests pass, including Send/dyn dispatch, cancellation
and failed recording. These are interface exercises, not real-provider acceptance
or durable cleanup tests. Independent review, workspace Clippy, format and docs
pass. SQLite v23/protocol v22 are unchanged.

M15.02 adds `load_report_prompt` and an owned, serializable v1 `ReportPrompt`
snapshot (text, project-relative path, project ID, current Git commit/blob IDs,
SHA-256). Only the chosen prompt must match HEAD and the stage-0 index exactly;
unrelated dirty files are allowed. Prompt provenance is independent of experiment
revision so improved analysis instructions do not require rerunning a family.
The loader performs no writes, default creation, normalization or filtering;
rejects uncommitted/invalid/oversized text and unsafe paths; bounds reads; checks
descriptor, file and ancestor identities; and revalidates HEAD/index after capture.
Git children receive a cleared environment with PATH and fixed controls, literal
pathspecs and bounded stdout. Tests cover exact bytes/immutability, index rejection,
SHA-1/SHA-256, nested projects/worktrees, literal filenames, isolated environment
and FIFO cases, plus four in-capture mutations. Eleven integration tests and one
unit parent pass (one isolated child entry is ignored outside its parents), along
with independent review, strict workspace Clippy, format, docs and diff-check.
This is capture only: runtime adapters, queue/ledger integration and context
staging remain later M15 tasks.
Versions are unchanged.

M15.03 adds `stage_agent_report_context`/`AgentContextDirectory`: per-invocation
private directory, fixed-name snapshot files and a v1 manifest with action/run/
project/family/generation identity, prompt provenance and per-file size/SHA-256.
Serialization is bounded before directory creation (16 MiB aggregate, including
manifest; previous Markdown at most 1 MiB). Files/directories are private and
synced before the owner is returned. Descriptor-relative creation/removal and
identity/hash preflight protect cleanup; changed, linked, replaced or unknown
entries are preserved without recursion. A failed parent sync can be retried
without adopting a newly reused path. Ten integration tests plus a unit parent
cover permissions, hashes, concurrency, boundaries, replacements, staging faults,
cleanup retries and exec descriptor closure (one child helper ignored outside its
parent). Strict workspace Clippy, format, docs and diff-check pass. Filesystem
materialization is not content sanitization. No external agent or database
integration/version change in this task.

M15.04 replaces raw context export with explicit report-only DTOs shared by every
view. Repository/host paths, names, commands, raw errors, configuration paths,
artifact metadata/Other detail and repair payloads cannot serialize through this
projection. Typed identities/states, checked fingerprints, finite numerical
metrics/classes/selection, artifact IDs and repair-presence summaries remain.
Unreported/invalid metadata stays unknown. Prompt and previous Markdown are never
silently edited: recognizable credential/host-path content rejects staging before
filesystem effects. These conservative checks do not prove that arbitrary or
encoded user-supplied text is secret-free. Manifest v2 distinguishes bounded raw
source hashing from projection v1/file hashes; the raw source is never staged.
`agent_request` binds a verified bundle to exact frozen prompt provenance. Fifteen
integration tests and the staging/cleanup unit parent pass, including no-exposure
sentinels across every file, preserved scientific data, unchanged source and
aggregate bounds. SQLite/protocol and the deterministic report path are unchanged.

M15.05 adds the daemon `PiPrintAdapter`: literal `--print --no-session --mode json`
invocation, tools/auto-input discovery disabled, isolated HOME/XDG/Pi state and
only explicitly supplied provider credential variables. Core freezes a verified
report-input envelope v1 (32 MiB cap) into the request; Pi reads it on stdin,
without reopening input files or receiving the final report path. Anonymous
temporary cwd avoids Pi's automatic system-prompt disclosure of the input-bundle
path. Concurrent bounded stdout/stderr, JSON completion/settlement validation,
observed model identity, optional deadline and cancellation are implemented.
Process-group cleanup observes exit with WNOWAIT before signaling/reaping, including
pipe-holding descendants. Runtime namespace replacement preserves foreign data.
Eleven fake-process tests and core agent/context tests pass with workspace strict
Clippy, format, docs and diff-check. Pi 1.5.2 help/public protocol code was inspected;
no real model invocation or A15.01 acceptance is claimed. CLI/supervisor selection
and real-provider opt-in smoke remain later tasks. SQLite v23/protocol v22 are
unchanged.

M15.06–M15.07 add `OpenCodeApiAdapter` for the published V2 `/api/*` profile:
explicit neutral server location/report agent, effective final wildcard deny,
idempotent session/message IDs, stable Igor title and ownership metadata. The
session sink acknowledges its ID before prompting; queued ACK, wait, final outcome
and bounded/paged message history are checked independently. Report selection uses
creation timestamps and exact own user input, not page/ID ordering or an earlier
success. Explicit cleanup validates ownership, descendants and foreign inputs;
automatic cleanup and durable pre-create intents are separate layers below.
Redirects/proxies/ambient credentials are disabled; optional Basic auth is explicit
and redacted. Ten mock-server tests pass with Pi regression tests, strict workspace
Clippy, format, docs and diff-check. Public OpenAPI/permission semantics inspected;
no real server session or inference called, and no acceptance claimed. CLI/worker/
supervisor integration remains pending.

M15.08 adds the managed `start_report`/`generate_with_cleanup` lifecycle with
independent generation and cleanup receipts. Success, failure, recorder errors,
panic, timeout and waiter cancellation trigger request-bound cleanup; a separate
30-second budget does not discard a valid report or mask the original error.
An owned background task completes cleanup after waiter drop; explicit cancel/wait
allows graceful runtime draining. Unconfirmed creates remain Pending even after
404/best-effort deletion, covering a delayed remote create. No-create failures do
not probe predicted sessions. Cleanup revalidates frozen input/model/scope and
descendants before DELETE, preserving changed or foreign state. Twenty mock API
tests (ten lifecycle), a terminal-result cancellation unit test, workspace Clippy,
format, docs and diff-check pass. This is process-local SDK lifecycle support;
durable intents/claims/restart reconciliation and the pre-retirement result journal
are still required before real consumer integration. The durable reservation layer
is described next; output journaling remains M15.14.

M15.09 adds SQLite v24 scoped `agent_sessions` intents, immutable peer/input/model
binding and one-shot invocation/retirement states. `start_persisted_report` commits
the reservation before any HTTP request; the persistent recorder authorizes
create/prompt/delete, heartbeats both resource and live parent leases and journals
cleanup independently of output. Cleanup claims can outlive the report action;
stale claims cannot authorize, observe, renew or ACK. Since SQLite cannot revoke
an already sent DELETE, an unprepared run with a managed session is never rebound
to another generation lease: a new run gets a new physical session ID. Only a
prepared output with retired sessions can resume publication, never reinvocation.
Unconfirmed creation stays pending despite 404. Legacy rows remain unknown and
unadopted. Ten new core tests and four DB/mock integration tests pass; the full
workspace all-features serial suite (247 persistence), strict Clippy, fmt/docs and
diff-check pass. No actual server/model calls. Protocol remains v22.

M15.10 adds an independent supervisor recovery worker, one intent at a time with
60s claims/heartbeat and a 30s HTTP cleanup budget. Global private-user config
explicitly authorizes up to 32 OpenCode endpoints and supplies credentials outside
the journal; bounded nonblocking reads reject symlinks/nonregular files and require
private permissions for passwords. Endpoint-filtered claims skip unauthorized
sessions without starving eligible work. No-create intents retire locally;
uncertain creation remains pending after 404. Pending receipts use configurable
1–3600s backoff (default60); shutdown drops in-flight work for lease-based replay.
New tests cover config/privacy/limits/FIFO, independent SQLite reopen, no-create,
uncertain create, live leases, backoff and a real supervisor startup recovering
failed deletion without another generation. M15.11–M15.18, output journaling M15.14
and acceptances remain open. Full workspace all-features serial tests, strict
Clippy, format, docs and diff-check pass (247 persistence, 27 OpenCode tests).

M15.11 adds an explicit `OpenCodeCliAdapter` for the local OpenCode 1.19.5
`--pure run --format json` profile. It uses literal argv, stdin with the verified
report envelope, a required private state parent and per-invocation HOME/XDG/DB,
with no ambient config/auth or project tools. A local 0600 intent is synced before
spawn; the first structured sessionID is journaled/synced and sent to the caller's
session sink while the process is live. Strict single-message JSON parsing rejects
foreign/mixed IDs, duplicate parts, tools, truncation, extra turns and incomplete
streams; model/version not observed in events remain unknown. Bounded concurrent
pipes, timeout/drop/descendant cleanup and independent idempotent session-delete
are tested with eight fake-process cases. Runtime evidence is retained on adapter
drop, including failure before any ID; cleanup checks owned runtime identities.
The SDK does not auto-switch from an uncertain API invocation to CLI. Integrating
CLI local-intent restart discovery/claims into session management and activation
is still required in M15.15–M15.18, alongside M15.14's pre-retirement output journal;
the M15.10 supervisor currently recovers API scopes only. No real model/session
was invoked. SQLite24/protocol22 remain unchanged; M15.12–18/acceptances are open.
Validation also reproduced a project-register/remove WAL reader-upgrade race with
an independent writer; both now reserve the writer before reading, with a regression
test that fails on the prior implementation. The existing API heartbeat fixture
uses a 3s lease and a 3.3s wait (still outliving the initial lease), avoiding its
previous 1s scheduling margin. Full workspace all-features serial tests pass
(248 persistence, 35 OpenCode), with strict Clippy, format, docs and diff-check.

M15.12 adds `capture_agent_report` and immutable `CapturedAgentReport`: verified
input is required before adapter invocation; captured text is bound to backend,
action/run/context/prompt/input and requested model with exact size/output SHA.
No destination, file I/O, publication or cleanup is part of capture. Extracted
UTF-8 bytes remain unchanged under a 64MiB bound, including text not yet valid as
Markdown; observed metadata stays separate from requested metadata. Read-only
request validation rejects stale run/input/context/model reuse. Three core tests,
an unverified-request contract test and three concrete transport tests cover
capture plus successful/failed generation with binary handwritten destinations
kept intact and undisclosed. M15.13 validation, M15.14 durable journaling and
consumer integration remain pending; SQLite24/protocol22 unchanged.
Full workspace all-features serial tests, strict Clippy, format, docs and
diff-check pass (248 persistence, 37 OpenCode, 12 Pi tests). No real model calls.

M15.13 adds a bounded CommonMark/GFM validator and a typed validated capture
required by the agent-specific staging API. The policy preserves accepted bytes,
requires prose and explicitly closed top-level fences, and rejects raw HTML,
images, reserved ownership markers, disallowed controls and links other than
fragments or HTTPS URLs without userinfo. Staging verifies the request, selected
generator and exact ready context, then uses the existing ownership and atomic
publication checks. Three validator tests and one staging integration test pass,
as do workspace all-features serial tests, strict Clippy, format, docs and diff
check. Durable provenance and the live consumer remain subsequent tasks.

M15.14 adds SQLite v25 with immutable validated Markdown and provenance per
report run, plus a separate terminal generation outcome. Managed OpenCode API
runs commit a capture or failure before session cleanup. Restart recovery skips
sessions with an authorized output read and no committed result, preserving the
remote source for reconciliation. The report repository also journals private
CLI/Pi captures under a live claim. Tested exact replay and reopen, stale owner
rejection and a failed COMMIT that prevents DELETE even after restart. Next:
wire generator selection and durable publication into the report consumer.

M15.15 connects the frozen project generator to the supervisor: deterministic,
Pi or managed OpenCode API, with operator-owned backend settings and no fallback.
SQLite v26 supports publication-only replay from a sealed body even if API
cleanup is still pending. An unsettled API session without a sealed body blocks
another invocation for that action. Fake Pi exercises project selection through
publication; mock OpenCode tests cover claim takeover and replay without another
prompt. The CLI override and operator session commands are subsequent tasks.

### Acceptance

- [x] `A15.01` Pi leaves no saved session when invoked by Igor.
- [x] `A15.02` OpenCode sessions disappear after Igor finishes.
- [x] `A15.03` A power-loss fixture leaves a cleanup record that succeeds after
  restart.
- [x] `A15.04` Agent failure preserves the deterministic report and experiment
  state.

Live verification: Pi 1.6.1 produced valid Markdown with GPT-6.2 Sol (`low`)
via ChatGPT OAuth and left the private runtime base empty. OpenCode 2.4.2
passed the V2 smoke with GPT-6.2 Sol via ChatGPT OAuth: Igor journaled valid
Markdown, retired the session and verified HTTP 404 for its exact ID. The
earlier 1.19.5 API preflight failed before generation. Neither live test used
API-key billing.

Closing review follow-up: the supervisor now reclaims interrupted output reads,
verifies the existing prompt and response, and commits the recovered body before
deletion. A SIGKILL fixture covers this window through publication without a
second prompt; foreign history and failed commits preserve the remote session.

Milestone 15 accepted after independent closure review confirmed the recovery
fix. SQLite v26 and daemon protocol v24. The complete workspace suite, strict
Clippy, format and documentation checks passed after the fix.

## Milestone 16: Assisted Diagnosis And Family Repair

Dependencies: milestones 11, 13, and 15.

### Tasks

- [ ] `M16.01` Define transient infrastructure, deterministic code, resource,
  cancellation, and unknown failure classifications.
- [ ] `M16.02` Implement deterministic classification rules before consulting an
  agent.
- [ ] `M16.03` Define diagnosis and repair prompts separately from report
  prompts.
- [ ] `M16.04` Create repair worktrees at the failed attempt revision.
- [ ] `M16.05` Record the worktree and cleanup action before invoking an agent.
- [ ] `M16.06` Invoke OpenCode or Pi with the failed attempt context and log
  excerpts.
- [ ] `M16.07` Enforce protected scientific configuration and data paths.
- [ ] `M16.08` Reject changes outside declared repairable code paths.
- [ ] `M16.09` Capture and hash the repair diff.
- [ ] `M16.10` Run project-configured validation commands without a default
  timeout.
- [ ] `M16.11` Record validation commands, outputs, and exit statuses.
- [ ] `M16.12` Create an Igor-specific candidate Git revision or immutable
  repaired snapshot.
- [ ] `M16.13` Require approval before applying a code repair.
- [ ] `M16.14` Identify all jobs in the affected family generation.
- [ ] `M16.15` Request approval before cancelling an obsolete active attempt.
- [ ] `M16.16` Gracefully cancel the obsolete attempt after approval.
- [ ] `M16.17` Mark the old generation superseded.
- [ ] `M16.18` Create a new generation containing every required seed.
- [ ] `M16.19` Pin every new member to the same repaired revision and unchanged
  scientific protocol.
- [ ] `M16.20` Implement `igor recovery show JOB_ID`.
- [ ] `M16.21` Implement recovery approve and reject commands.
- [ ] `M16.22` Ensure a transient retry does not create a new generation.
- [ ] `M16.23` Add end-to-end repair tests using a disposable Git repository and
  fake agent.
- [ ] `M16.24` Add tests proving scientific JSON and pending jobs cannot be
  silently modified.

### Acceptance

- [ ] `A16.01` A validated code repair reruns every seed in a new generation.
- [ ] `A16.02` No aggregate mixes old and repaired code.
- [ ] `A16.03` A running obsolete attempt is never cancelled without approval.
- [ ] `A16.04` Repair artifacts are cleaned after durable capture according to
  policy.
- [ ] `A16.05` Milestones 15-16 complete the assisted `v0.4` workflow.

## Milestone 17: Doctor, Hardening, And Release Packaging

Dependencies: milestones 0-16.

### Tasks

- [ ] `M17.01` Implement `igor doctor` checks for config, SQLite, socket,
  systemd, cgroups, Docker, GPUs, agents, Telegram, disk, leases, units,
  containers, worktrees, and sessions.
- [x] `M17.02` Implement `igor db check`.
- [x] `M17.03` Implement `igor db migrate`.
- [x] `M17.04` Implement `igor db backup`.
- [x] `M17.05` Add stable exit-code documentation.
- [x] `M17.06` Add protocol and config compatibility documentation.
- [x] `M17.07` Add security documentation for trusted-user operation, Docker,
  hooks, agents, secrets, and path boundaries.
- [x] `M17.08` Audit every subprocess environment for secret leakage.
- [x] `M17.09` Audit every destructive operation for scope validation,
  dry-run, confirmation, and idempotency.
- [ ] `M17.10` Add crash-injection tests around state transitions and filesystem
  publication.
- [ ] `M17.11` Add database corruption and recovery documentation.
- [ ] `M17.12` Add storage-pressure warnings without automatic deletion of
  successful current-generation artifacts.
- [ ] `M17.13` Add shell completions and man-page generation.
- [ ] `M17.14` Produce reproducible release binaries for supported Linux targets.
- [ ] `M17.15` Document installation through release binaries and Cargo.
  - [x] Cargo-from-Git installation brought forward before M15 for personal
    testing: pinned M14 revision, native prerequisites, updates, CPU-only quick
    start and isolated installed-binary smoke. HTTPS Git installation and the
    CI local-Git source command verified; see `tests/INSTALLATION.md`.
  - [ ] Document packaged release-binary installation when releases exist.
- [ ] `M17.16` Add release checks for licenses and dependency advisories.
- [ ] `M17.17` Run all quality gates and opt-in integration suites on a clean
  machine or VM.
- [ ] `M17.18` Paginate job and event history responses before supporting queues
  whose serialized history can exceed the local protocol frame limit.

### Final Optimization And Reengineering Phase

Persistence-test review requested during M14 acceptance: profile per-test and
fixture costs before optimizing the 237-test baseline (195.39 s in the local
serial run). Review shared report/GC setup, parameterize truly equivalent variants
while preserving barrier/reopen/concurrency coverage, and split the ~8k-line
`tests/persistence.rs` entrypoint into cohesive domains. Track this under
M17.19–M17.22, comparing runtime before/after; reducing test-function counts alone
does not reduce the cost of unchanged scenarios and fresh SQLite fixtures.

- [ ] `M17.19` Establish reproducible baselines for representative queue,
  scheduling, recovery, SQLite, CLI, and supervisor workloads: throughput,
  p50/p95 latency, peak memory, allocations, and database query costs where
  applicable. Record the fixture, environment, and thresholds before changes.
- [ ] `M17.20` Review module boundaries and responsibilities across core,
  worker, supervisor, persistence, and CLI. Refactor measured hotspots or
  duplicated logic into cohesive modules without changing public contracts or
  weakening recovery, transaction, or security invariants.
- [ ] `M17.21` Optimize proven bottlenecks (queries and indexes, allocations,
  scheduling, I/O, or contention) with before/after measurements; retain only
  changes with a demonstrated benefit and no significant regression elsewhere.
- [ ] `M17.22` Add focused regression and benchmark coverage for the refactored
  paths, including crash/restart and concurrency invariants, and document the
  resulting architecture and measurements.
- [ ] `M17.23` After optimization, rerun M17.17 quality gates, opt-in integration
  suites, and release checks on a clean machine or VM before Hito 17 acceptance.

### Acceptance

- [ ] `A17.01` `igor doctor` distinguishes required failures from optional
  unavailable integrations.
- [ ] `A17.02` A fresh Linux user can install and operate Igor from documented
  steps.
- [ ] `A17.03` No test or diagnostic uses active Sleep_CNN state.
- [ ] `A17.04` Release artifacts include licenses, checksums, and version info.
- [ ] `A17.05` Before/after results show that targeted hotspots meet their
  predeclared performance goals without significant latency, throughput, or
  memory regression in representative workloads.
- [ ] `A17.06` Refactored modules preserve public behavior, SQLite and event
  history, lease fencing, recovery, security boundaries, and release checks.

## Milestone 18: Sleep_CNN Adapter And Migration

Dependencies: milestone 17 and completion of legacy Sleep_CNN job `#63` plus
all terminal curator actions.

### Safety Gate

- [ ] `G18.01` Confirm jobs `#61`, `#62`, and `#63` are terminal.
- [ ] `G18.02` Confirm no Sleep_CNN container is active.
- [ ] `G18.03` Confirm queue and curator outboxes have no pending actions.
- [ ] `G18.04` Freeze new submissions to the legacy queue.
- [ ] `G18.05` Obtain explicit approval before stopping legacy services.

### Tasks

- [ ] `M18.01` Back up both legacy SQLite databases through the SQLite backup
  API rather than copying WAL-mode main files.
- [ ] `M18.02` Back up legacy snapshots, logs, manifests, and service units.
- [ ] `M18.03` Run integrity checks against every database backup.
- [ ] `M18.04` Define and document a versioned legacy export format.
- [ ] `M18.05` Export jobs, attempts, notification state, and curator history.
- [ ] `M18.06` Import legacy records with preserved legacy IDs and source labels.
- [ ] `M18.07` Keep imported legacy history terminal and immutable.
- [ ] `M18.08` Create a Sleep_CNN `.igor/project.toml`.
- [ ] `M18.09` Define Sleep_CNN direct and Docker execution profiles.
- [ ] `M18.10` Define the GNN family and seed-generation contract.
- [ ] `M18.11` Define immutable scientific config and dataset paths.
- [ ] `M18.12` Implement the Sleep_CNN metric extractor.
- [ ] `M18.13` Add the versioned Sleep_CNN report prompt.
- [ ] `M18.14` Configure successful, failed, and superseded artifact retention.
- [ ] `M18.15` Validate a disposable process job.
- [ ] `M18.16` Validate a disposable Docker job without GPU.
- [ ] `M18.17` Validate a small GPU smoke family outside the legacy queue.
- [ ] `M18.18` Validate Telegram and report generation.
- [ ] `M18.19` Enable Igor only for new Sleep_CNN experiments.
- [ ] `M18.20` Preserve old databases and snapshots read-only until imported
  history and new operation have been verified.
- [ ] `M18.21` Remove legacy services only after an explicit final approval.

### Acceptance

- [ ] `A18.01` Imported history matches legacy job and attempt counts.
- [ ] `A18.02` Imported history cannot be accidentally scheduled.
- [ ] `A18.03` A new Sleep_CNN family runs, extracts metrics, notifies, and
  generates a report through Igor.
- [ ] `A18.04` The old queue remains recoverable until migration sign-off.
- [ ] `A18.05` The full `v1.0` acceptance criteria in `DESIGN.md` are satisfied.

## Final Release Checklist

- [ ] `R1` Review every fixed decision in `DESIGN.md` against implementation.
- [ ] `R2` Run `cargo fmt --check`.
- [ ] `R3` Run Clippy for all targets and features with warnings denied.
- [ ] `R4` Run all workspace tests.
- [ ] `R5` Run documentation tests.
- [ ] `R6` Run process, Docker, systemd, agent, crash, and migration suites.
- [ ] `R7` Run a clean-machine installation test.
- [ ] `R8` Verify that defaults impose no CPU, memory, or execution timeout.
- [ ] `R9` Verify exclusive GPU and unknown-job host reservation.
- [ ] `R10` Verify family-wide rerun after approved code repair.
- [ ] `R11` Verify cleanup of failed and superseded large artifacts.
- [ ] `R12` Verify ephemeral Pi and OpenCode session behavior.
- [ ] `R13` Verify useful Telegram result messages.
- [ ] `R14` Verify deterministic and prompted `RESULTS.md` generation.
- [ ] `R15` Back up the release database and restore it into a clean state root.
- [ ] `R16` Tag the release only after all checks and migration sign-off pass.
