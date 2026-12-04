# Fault injection for postgres-lakesoul

Status: in progress. Steps 1 and 2 are partly done in the WIP commit
`8761c19` (registry plus metadata and write-path points; only
`lakesoul-common` is compiled and tested so far).

## Goal

Add in-process fault injection that serves both deterministic contract tests
and chaos runs in test or staging deployments.

Today every injected fault lives outside the server process:
`tests/support/metadata_faults.rs` has a TCP proxy that drops a `COMMIT` reply
or holds a `Parse`, and PL/pgSQL triggers on the metadata tables that raise or
block. Those cannot reach points inside the process, such as the gap between
writing data files and publishing them, a panic in the detached publication
task, a worker failing after it wrote files, or a subscriber crashing between
its data commit and its progress update.

## Decisions

| Question | Decision |
|---|---|
| Purpose | Both: deterministic named points for tests, plus probability and count modifiers for chaos runs |
| Control | Start-up flags/env **and** SQL; the SQL surface follows PostgreSQL 18's `injection_points` module |
| Gating | Runtime flag, always compiled in; no Cargo feature, so the CI cache feature supersets stay unchanged |
| First sites | COMMIT publication, file writes and cleanup, distributed workers, runners |

## Design

### Registry: `lakesoul_common::injection_point`

The registry lives in `lakesoul-common` rather than in `postgres-lakesoul`:

- several chosen sites are in other crates: file writes and distributed write
  tasks in `lakesoul-datafusion` (which runs inside `lakesoul-worker`), and the
  metadata `COMMIT` in `lakesoul-metadata`;
- contract tests run distributed workers as tasks inside the test process, so a
  test can arm worker-side points directly in its own registry.

Each process has one registry. A site is one call:

```rust
lakesoul_common::injection_point::run("write-file-flush", Some(&target)).await?;
```

When fault injection is off, a site costs one relaxed atomic load. The module
also exposes `enable`, `attach`, `attach_all` (start-up list), `detach`,
`wakeup`, `calls` and `list`.

### Action grammar

```text
action := [ "when(" arg ")" ] step { "->" step }
step   := [ percent "%" ] [ count "*" ] kind [ "(" argument ")" ]
```

| Kind | Effect |
|---|---|
| `off` | nothing; skips hits in a chain, as in `2*off->error` |
| `error[(message)]` | the site fails with `error triggered for injection point <name>` |
| `notice[(message)]` | logs `notice triggered for injection point <name>` and continues |
| `wait` | blocks the site until `wakeup` or `detach` |
| `sleep(ms)` | delays the site |
| `panic[(message)]` | panics in the calling task |
| `exit[(code)]` | ends the process at once, without cleanup (default code 1) |

`error`, `notice` and `wait` behave as in PostgreSQL 18; the others are
LakeSoul extensions. Rules:

- a step with `n*` fires n times, then the next step takes over; only the last
  step may omit the count; once every step is used up the point stays attached
  but does nothing;
- `p%` fires the step on that share of hits; a hit it skips does not use up the
  count;
- `when(arg)` limits the point to hits whose site argument equals `arg` (write
  sites pass `namespace.table`), so concurrent tests can each fault their own
  table;
- messages use PostgreSQL's wording, e.g. `could not find injection point %s to
  wake up` and `could not detach injection point "%s"`; attaching a name twice
  fails with `injection point "%s" already defined`.

### Control surface

**Server (`postgres-lakesoul`)**

- `--fault-injection` / `LAKESOUL_PG_FAULT_INJECTION`: turns the registry on.
- `--injection-points 'name=action;...'` / `LAKESOUL_PG_INJECTION_POINTS`:
  points attached at start-up. Giving points without the switch fails start-up.
- Child processes (subscriber, subscription runner, index runner) get both
  settings through their environment, so start-up points apply to every
  process of the server. Points attached through SQL apply only to the server
  process.

**Worker (`lakesoul-worker`)**

- `--fault-injection` / `LAKESOUL_WORKER_FAULT_INJECTION` and
  `--injection-points` / `LAKESOUL_WORKER_INJECTION_POINTS`. No SQL surface.

**SQL functions** (registered per session, only when the switch is on; without
it they do not exist and calls fail with `42883`):

| Function | Returns | Notes |
|---|---|---|
| `injection_points_attach(name text, action text)` | NULL (closest to PG's `void`) | as in PG 18 |
| `injection_points_detach(name text)` | NULL | also releases waiters |
| `injection_points_wakeup(name text)` | NULL | fails when nothing waits, as in PG 18 |
| `injection_points_stats_numcalls(name text)` | `bigint` | NULL when not attached |
| `lakesoul_injection_points()` | `(point_name, action, calls, waiters)` | LakeSoul extension; tests poll it to see that a `wait` was reached |

`lakesoul_injection_points()` reads the registry when it is scanned, not when
it is planned, so a re-executed prepared statement sees current values. PG 18's
`injection_points_run`, `_cached`, `_load` and `_set_local` are not provided.

### Sites

| Point | Location | What an `error` there stands for |
|---|---|---|
| `metadata-commit-before` | `lakesoul-metadata`: all six publication `COMMIT`s (`try_commit_truncate`, `commit_append_files`, `commit_metadata_transaction`, `commit_append`, `publish_compacted_snapshot`, `MetadataTransaction::commit`) | definite failure before `COMMIT`: rollback, files deleted |
| `metadata-commit-after` | same six, after `COMMIT` succeeded | lost reply: `InsertCommitOutcomeUnknown` (`40003`), files kept, data published |
| `transaction-publish` | `src/transaction.rs` `publish()`, before the metadata commit | definite failure; `panic` exercises the "publication task panicked" (`40003`) path; `wait` holds a `COMMIT` |
| `write-file-flush` | `write_exec.rs` `pull_and_sink`, before each `flush_and_close` | object-store upload failure; the writer is aborted (runs on workers in distributed mode) |
| `write-task-report` | `write_exec.rs` `write_all`, after all files are written, before the report | task failure after writing files; `panic` leaves files to the coordinator's sweep by statement id (remote) or GC (local) |
| `commit-reports` | `write_exec.rs` `commit_reports`, after every report arrived | coordinator-side failure; takes the failed-report-stream cleanup path |
| `remove-files` | `insert_only.rs` `remove_files` | delete failure; files stay for GC; also covers `ROLLBACK` and failed-`COMMIT` cleanup via `discard_staged_writes` |
| `subscription-commit` | `src/subscribe/sink.rs` `commit_outputs_with_id`, before the data commit | subscriber commit failure (argument: target table) |
| `subscription-progress` | `src/subscribe/runner.rs` `flush` / `flush_multi`, MySQL `flush_all`: after the data commit, before the progress update | `exit` crashes between data commit and progress (argument: subscription id) |
| `subscription-reconcile` | `src/subscribe/supervisor.rs` `reconcile` | reconcile failure, logged by the caller |
| `index-runner-build` | `src/index_runner.rs` `build_table` | build failure, retried next tick (argument: `namespace.table`) |
| `index-runner-heartbeat` | `src/index_runner.rs` `spawn_heartbeat` | lease loss: the heartbeat ends, the runner stops building until it re-acquires the lease |
| `job-execute` | `src/jobs/runner.rs` `run_one`, before execution | job fails with `XX000`; `exit` tests recovery with `retry_on_restart` (argument: query id) |
| `job-publish` | `src/jobs/runner.rs` `run_one`, before `publish_success` | `exit` crashes after the job ran but before success is recorded |

A point placed where real errors cannot occur would inject an impossible state:
an `error` after a successful `COMMIT` that the caller reads as a definite
failure would delete published files. That is why `metadata-commit-after` maps
its error to `InsertCommitOutcomeUnknown` and nothing else.

### Error-type change

`LakeSoulMetaDataError::InsertCommitOutcomeUnknown` wrapped a concrete
`tokio_postgres::Error`, which code outside the driver cannot construct. It
now wraps `Box<dyn std::error::Error + Send + Sync>` (done in `8761c19`). The
three constructors in `lakesoul-metadata` box the driver error; matches with
`(_)` (including `python/src/metadata.rs`) and Display-only bindings
(`src/transaction.rs`, `compaction_coordinator.rs`) are unaffected. Still to
update: the three test constructors in `src/server/tests.rs` (add `.into()`).

## Tests

**Unit (`lakesoul-common`, done):** grammar, malformed actions, disabled
registry, PG messages, chains and counts, percentages, `when`, wait/wakeup and
detach, a cancelled waiter, panic, all-or-nothing `attach_all`.

**Unit (`postgres-lakesoul`):** CLI probe tests for the two flags and their
env names; start-up refuses points without the switch.

**Harness (`tests/support/mod.rs`):** a `fault_injection` field on
`StartupState`, a `Fixtures::FaultInjection { distributed }` variant, and
`run_fault_injection_suite(distributed, suite)`. The child gets
`--fault-injection` only for that suite; every other suite removes
`LAKESOUL_PG_FAULT_INJECTION` and `LAKESOUL_PG_INJECTION_POINTS` from the
child's environment so an operator's settings cannot leak in.

**Contract (`tests/contracts/injection_point_contract.rs`, registered in
`tests/contracts.rs`):**

1. The SQL surface: attach, list, stats, detach; PG error messages for an
   invalid action, a duplicate attach, an unknown detach, a wakeup with no
   waiter.
2. Without `--fault-injection` the functions do not exist (`42883`).
3. `metadata-commit-before=1*error` on `INSERT`: the statement fails, no new
   commit, no files left in the table directory; the next `INSERT` succeeds.
4. `metadata-commit-after=1*error` on `INSERT`: `40003`, the rows are visible
   and the files are kept.
5. `transaction-publish=1*panic` on `COMMIT`: `40003`.
6. `write-file-flush=when(<ns.table>) wait`: an `INSERT` blocks until
   `lakesoul_injection_points()` shows one waiter, then `wakeup` lets it
   finish.
7. `job-execute=1*error`: the detached query ends `failed` with the injected
   message.
8. Distributed suite: arm `write-task-report=when(<ns.table>) 1*panic` in the
   test process (the workers are in-process), run a distributed `INSERT`, and
   check it fails and leaves no files.

## Docs

- `rust/postgres-lakesoul/FAULT_INJECTION.md`: switches, grammar, SQL
  functions, the site table and what each point's `error`/`panic`/`exit`
  means, and a warning that the switch is for test and staging servers only.
- `website/docs/reference/configuration.md`: rows for the four environment
  variables.
- A pointer from `rust/postgres-lakesoul/README.md`.

## Work order

- [x] 1. Registry, grammar and unit tests in `lakesoul-common` (`8761c19`)
- [ ] 2. Metadata and write-path sites — edits in `8761c19`, **not compiled
      yet**; run `cargo check -p lakesoul-metadata -p lakesoul-datafusion`
- [ ] 3. Server: `src/injection.rs` (clap args, start-up configuration, child
      environment, SQL functions and `lakesoul_injection_points()`),
      registration in `src/session.rs`, `transaction-publish`, child
      environment in `subscribe/supervisor.rs` and `index_runner.rs`, fix
      `src/server/tests.rs`
- [ ] 4. Runner sites (subscriptions, index runner, jobs)
- [ ] 5. Worker flags in `lakesoul-worker/src/main.rs`
- [ ] 6. Harness option and contract tests
- [ ] 7. Docs
- [ ] 8. `cargo fmt`, `cargo clippy`, the `postgres-lakesoul` lib tests, the new
      contract module with both `LAKESOUL_IO_USE_V2_MERGE` settings, and
      `lakesoul-metadata` / `lakesoul-datafusion` tests

## Open questions

- **Who may call the SQL functions?** Under `--rbac`, limit them to domain
  admins, or is "only exists with `--fault-injection`" enough?
- **Arguments for metadata points.** `metadata-commit-*` pass no argument, so
  `when()` cannot filter them. Pass the table id (several tables per
  transaction-block commit)?
- **Runtime arming of children.** SQL-attached points reach only the server
  process; children see only start-up points. Is that enough, or do subscriber
  and runner children need runtime arming (an IPC channel or a metadata
  table they poll)?

## Running the tests locally

Run Cargo inside the dev shell (`nix develop --offline -c ...`). The contract
tests need a metadata PostgreSQL on `127.0.0.1:5432` with user, password and
database `lakesoul_test`. A throwaway one in a temporary directory:

```sh
initdb -D "$PGDATA" -U lakesoul_test --pwfile=<file containing lakesoul_test> -A md5
pg_ctl -D "$PGDATA" -l "$PGDATA/pg.log" -o "-p 5432" -w start
PGPASSWORD=lakesoul_test createdb -h 127.0.0.1 -U lakesoul_test lakesoul_test
./script/meta_init_for_local_test.sh -j 1
```

The init script connects to a database named after the user, so `createdb`
must run first. Set `LAKESOUL_PG_URL`, `LAKESOUL_PG_USERNAME` and
`LAKESOUL_PG_PASSWORD` as in `AGENTS.md`, and stop the server with
`pg_ctl -D "$PGDATA" stop` afterwards.
