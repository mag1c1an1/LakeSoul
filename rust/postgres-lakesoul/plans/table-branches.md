# Iceberg-like table branches for LakeSoul (PostgreSQL wire)

## Context

LakeSoul has snapshots and tags (read-only names for frozen per-partition
versions) and time travel, but no way to write to an isolated line of history
and publish it later. The goal is Iceberg-style branches: create a branch from
main (or a tag, snapshot, or timestamp), read and write it with ordinary SQL,
then fast-forward main to it (write–audit–publish).

The hard constraint: every partition has one linear version line —
`partition_info` PK `(table_id, partition_desc, version)` — and every "latest"
query, commit CAS, the compaction trigger, IVM changelogs and the JVM/Flink
cleaners assume it. Branches therefore get their own version tables; main and
every other engine keep working unchanged.

## Decisions (from the user)

| Topic | Decision |
|---|---|
| Engines | Metadata + postgres-lakesoul (and the lakesoul-datafusion pieces it uses). Spark/Flink/Python keep reading main only; all cleaners must keep branch data alive |
| Syntax | Name form `t.branch_<b>` for reads and writes (also `public.t.branch_<b>`); session `SET lakesoul.branch = 'b'`. Explicit name beats the session setting; `t.branch_main` is main |
| Publishing | Fast-forward main to a branch only |
| Retention | Branch data kept until `DROP BRANCH`; no expiry |
| JVM cleaners | Fix Spark/JVM cleaners that ignore pins in this work (Phase 0) |

## Design

**Storage** (new migration `script/metadata-migrations/V4000005__table_branches.sql`,
mirrored in `script/meta_init.sql` and `rust/postgres-lakesoul/helm/lakesoul-pg/files/meta_init.sql`;
`meta_cleanup.sql` and `meta_rbac_init.sql` RLS policies modelled on `partition_info`):
- `table_branch(table_id → table_info ON DELETE CASCADE, branch, pin_snapshot_id, source_kind, source_ref, created_at, fast_forwarded_at, creator, domain)`, PK `(table_id, branch)`, `CHECK (branch ~ '^[a-z0-9_]{1,56}$' AND branch <> 'main')`.
- `table_branch_base(table_id, branch, partition_desc, version)`: main's heads at creation / last fast-forward (the fast-forward precondition).
- `branch_partition_info`: the `partition_info` columns plus `branch`, PK `(table_id, branch, partition_desc, version)`; no trigger, so compaction never touches branches. Created by copying main's heads (including empty snapshots), so branch reads never consult `partition_info`.
- `data_commit_info` stays shared (UUID commit ids).

**Pins — one hidden "pin snapshot" per branch** (not a new predicate, because
`DropSnapshot` (`lakesoul-metadata/src/lib.rs:637`) and Python `purge.py:115` /
`vacuum.py:74` derive liveness from `snapshot_commit` only):
- Each branch owns a `table_snapshot` row with description `lakesoul:branch:<b>`.
- Base commits get `snapshot_commit` rows with their real version (pins `partition_info` too, which Flink TTL relies on); branch-written commits get rows with `version = -1` and `data_commit_info.pinned = true` (Rust/Flink cleaners read the flag).
- Fast-forward upserts rows to the new main versions; pins only grow until `DROP BRANCH`.
- `DropSnapshot` gets a guard refusing pin snapshots, applied to all four CTEs. Tag DDL, `lakesoul_table_scan(...,'snapshot_id',...)` and snapshot listings refuse or hide pin snapshots.

**Reads**: `LakeSoulTableProvider` gets a separate `branch: Option<Arc<str>>` field and `branch_view()` (not a `TableReadSnapshot` variant: branch views must be writable and their captured CAS heads must win during UPDATE scans). Branch heads are read on the primary, uncached. Index pushdown is off on branches; branch + time travel is refused (0A000).

**Writes**: all branch writes publish through `commit_data_commits_in_transaction` with strict CAS (upsert on a branch never rebases; conflicts are 40001). `TransactionTableCommit` gains `branch` and `cleared_partitions` (DeleteCommit with an empty snapshot, for TRUNCATE / partition clear). Inline index maintenance is skipped for branches.

**Fast-forward** (`ALTER TABLE t FAST FORWARD main TO b`), one metadata transaction:
1. `table_info` FOR UPDATE (session lock_timeout → 55P03) + identity check; `table_branch` FOR UPDATE.
2. Main heads must equal `table_branch_base` exactly, else 55000 (retrying cannot help).
3. Per partition changed on the branch, insert main version head+1 (or 0): AppendCommit if main's snapshot is a prefix of the branch's, DeleteCommit if the branch's is empty, else UpdateCommit. 23505 → 40001. IVM handles all three (incremental / rebuild / partition deleted).
4. Update `table_branch_base`, upsert pin rows, pin the new `partition_info` rows; wrap COMMIT with `before_commit`/`after_commit` (fault injection); then `build_pending_indices` (`lakesoul-datafusion/src/index_maintenance.rs:35`) for main.

**DROP BRANCH**: lock, delete `table_branch` (cascades), delete the pin snapshot and recompute pins (DropSnapshot SQL without the guard), delete rows of commits only the branch referenced, and queue their `add` paths through the `insert_compaction_discards` SQL (`metadata_client.rs:~5166`) so the retention window protects running scans.

Known cost: any main commit (including compaction) makes fast-forward impossible until the branch is recreated; old base versions stay pinned until the branch is dropped.

## SQL surface

```sql
ALTER TABLE t CREATE BRANCH [IF NOT EXISTS] b
  [AS OF VERSION <snapshot_id> | AS OF TAG <tag> | AS OF timestamp '<rfc3339>'];
ALTER TABLE t DROP BRANCH [IF EXISTS] b;
ALTER TABLE t FAST FORWARD main TO b;
SHOW BRANCHES t;                       -- SELECT * FROM lakesoul_branches('t')
SELECT ... FROM t.branch_b;  INSERT INTO t.branch_b ...;  UPDATE/DELETE/TRUNCATE/COPY t.branch_b
SET lakesoul.branch = 'b';  RESET lakesoul.branch;  DISCARD ALL;  SELECT set_config('lakesoul.branch','b',false);
```

| Case | SQLSTATE |
|---|---|
| Branch DDL in a block; branch + time travel; FF target not main; IVM/subscription target; SET LOCAL | 0A000 |
| Branch exists | 42710 (IF NOT EXISTS → NOTICE) |
| Missing branch in DROP/FF, or at scan/commit (session setting, concurrent drop) | 42704 |
| `t.branch_x` where branch x does not exist | 42P01 |
| Create/drop a branch named `main` | 42939 |
| Invalid branch name | 42602 |
| Missing AS OF VERSION → 22023; missing tag → 42704 | |
| Main moved (FF diverged) | 55000 |
| FF lock timeout | 55P03 |
| Write conflict, lost FF race | 40001 |
| No privilege → 42501; table not visible → 42P01 | |

Branch DDL requires `require_table_ddl` (`postgres-lakesoul/src/acl.rs:480`). Branch reads/writes use the base table's privileges, RLS and column grants (keyed on the provider's `table_info`).

## Phases

### Phase 0 — cleaners respect pins (ships alone; also fixes tags)
- `lakesoul-metadata/src/lib.rs:637` DropSnapshot: guard pin snapshots in all four CTEs.
- Spark `CleanExpiredData.scala`, `CleanOldCompaction.scala`, `DBManager.getDeleteFilePath` / `deleteSinglePartitionMetaInfo`: filter files through `DBManager.getPinnedFilePaths` (`DataCommitInfoDao.java:75`), add `pinned = false` to row deletes; `CleanOldCompaction` skips directories containing pinned paths.
- `DataCommitInfoDao.java:123` JDBC fallback and `lib.rs:840` `DeleteDataCommitInfoByTableIdAndPartitionDesc`: add `and pinned = false`.

### Phase 1 — storage and metadata API
- Migration and SQL scripts above.
- New `rust/lakesoul-metadata/src/branch.rs` (`impl MetaDataClient`, Rust-only SQL like `partition_cleanup.rs`): `create_branch(table, name, BranchSource{Head|Snapshot|Tag|AsOfMs})` (one CTE modelled on CreateSnapshot/CreateSnapshotAsOf `lib.rs:568-636`, identity lock via `lock_table_identity`), `drop_branch`, `list_branches`, `get_branch`, `get_branch_partition_info` (DISTINCT ON), `fast_forward_main`.
- `error.rs`: `BranchNotFound`, `BranchDiverged`.
- `metadata_client.rs`: `TransactionTableCommit` (`:616`) + `branch`, `cleared_partitions` (derive Default; update construction sites); branch-aware `commit_data_commits_in_transaction` (`:401`) — lock `table_branch` FOR SHARE, branch head read/insert, `pinned = TRUE`, `snapshot_commit(…, -1, id)` ON CONFLICT DO NOTHING; sort/dedupe by `(table_id, branch)`; `commit_append` takes a branch.

### Phase 2 — branch DDL
- New `rust/postgres-lakesoul/src/branch.rs`: reuse `snapshot.rs` tokenizer/`Cursor`/`dollar_tag`/`parse_sentinel` (make `pub(crate)`); `rewrite()` → `SELECT pg_catalog.lakesoul_branch_ddl($tag$…$tag$)` and `lakesoul_branches('t')`; call it before `snapshot::rewrite` at `server.rs:197` and `server.rs:1325`.
- `BranchDdlHook` next to `SnapshotDdlHook` (`server.rs:1179`): `reject_in_transaction` (`ddl.rs:2064`), resolve ignoring session pins, `require_table_ddl`, primary client, bump settings generation (`ddl.rs:1984`).
- `BranchesFunction` next to `TagsFunction` (`session.rs:832`).
- Map `BranchNotFound`/`BranchDiverged` in `map_statement_error` (`server.rs:270`) and the commit-error mappers.

### Phase 3 — reads and name resolution
- `lakesoul-datafusion/src/datasource/table_provider.rs`: `branch` field, `branch_view`, copy in `snapshot_view*` (`:302-354`); `read_partition_info` (`:357`) branch arm; precedence in `list_partition_file_infos_for_scan` / `list_files_for_scan` (`:517`, `:1643`): captured snapshot for `(table_id, branch)` → branch heads → main; `scan_snapshot` (`:1525`) keyed by branch; `staged_commits` gets the branch; index pushdown off (`:2703`); vector listing cache (`:157`) bypassed and `vector_batch_search` refused on branches; `primary_snapshot` (`:1395`) returns branch heads; `FixedSnapshot` (`write_mode.rs:351`) + `branch`.
- `postgres-lakesoul/src/catalog.rs`: `PgLakeSoulCatalog::schema` (`:424`) returns a `BranchSchema(t)` resolving only `branch_<b>` via `PgPublicSchema::table`; `PgDatabaseCatalogList::catalog("public")` (`:568`) alias for `public.t.branch_b` when no database is named public; `PgPublicSchema::table` (`:304`, `:341`) applies `lakesoul.branch` lazily after the time-travel pin (existence checked at scan/commit, not at resolution, so introspection paths keep working).
- Session setting: copy every `lakesoul.read.time_travel` touch point — `pg_settings.rs:47/139`, `session_settings.rs:281/493/873`, `pg_compat.rs:467`, `transaction_settings.rs:34`; detached jobs capture it (`jobs/mod.rs:112`, `jobs/runner.rs:214`).
- Refuse branch views in `time_travel.rs:89` and in CREATE MATERIALIZED VIEW (`ddl.rs:860`).

### Phase 4 — autocommit writes
- `lakesoul-datafusion/src/planner/physical_planner.rs:199-230`: look the table up by `source_provider.table_info().table_name` and carry the branch through `with_table_info` (today a session-branch INSERT would write main).
- `table_provider.rs:2598` `insert_into` passes the branch; `metadata_format.rs` checks `FixedSnapshot.branch` (`:245`), captures branch heads for insert-only (`:322-370`), `LakeSoulCommitExec::with_branch` (`:383`).
- `write_exec.rs` `wait_for_commit`: Deferred → `StagedWrite.branch`; InsertOnly/Update/Merge → strict branch `TransactionTableCommit`; append → `commit_append(branch)`; skip `maintain_indexes`.
- `postgres-lakesoul/src/delete.rs` (`:385`, `publish_rewrite` `:549`), `planner/delete/keyed.rs:806`, `truncate.rs:209/331` (`cleared_partitions`).
- `insert.rs:1381` `target_reference` accepts `[t, branch_b]`, `[public, t, branch_b]`, `[db, t, branch_b]`; ACL calls use the provider's table name.

### Phase 5 — fast-forward and drop (algorithms above), in `branch.rs` + the DDL hook; refuse FF for IVM-owned tables and subscription targets.

### Phase 6 — transaction blocks
- `StagedWrite.branch` (`write_mode.rs:481`); `staged_commits(table_id, branch)` (`write_mode.rs:532`, `transaction.rs:321`, `delete.rs:490`) — this overlay fix is needed even if blocks refused branch DML; `publish` groups by `(table_id, branch)` (`transaction.rs:612-698`); `maintain_indexes` skips branches (`transaction.rs:805`).
- Until Phase 6 lands, branch DML in a block is refused with 0A000.

### Phase 7 — docs
- `website/docs/engine/postgres/` branches page (syntax, semantics, SQLSTATEs, retention cost), `website/docs/reference/configuration.md` (`lakesoul.branch`), update `dev/embodied-snapshot-tag-design.md` (branches no longer out of scope).

## Reused pieces
- Snapshot pin CTEs (`lib.rs:568-669`), `lock_table_identity` (`metadata_client.rs:~5283`), `commit_data_commits_in_transaction` CAS logic, `insert_compaction_discards` SQL, `before_commit`/`after_commit` injection points.
- Tag DDL machinery (`snapshot.rs` rewrite/tokenizer/sentinel hook), `TagsFunction` pattern, time-travel session-setting plumbing, `pin_session_read` pattern, `require_table_ddl`, `reject_in_transaction`, `build_pending_indices`.

## Risks still unverified
- DataFusion qualifier matching for `t.col` / `branch_b.col` against `t.branch_b` (may need an alias of `t`).
- ACL calls given a written `public.t` name.
- JVM writers on the JDBC fallback may not take `table_info` FOR SHARE (the 23505 guard still catches races).
- Older native libraries without the DropSnapshot guard could drop a pin snapshot.

## Verification

Run Cargo inside `nix develop --offline -c`; start a throwaway metadata PostgreSQL (initdb, `createdb lakesoul_test`, `./script/meta_init_for_local_test.sh -j 1`) and set `LAKESOUL_PG_URL/USERNAME/PASSWORD`.

- **Metadata contracts** — new `rust/lakesoul-metadata/tests/metadata_contracts/branch.rs`: create from head/snapshot/tag/timestamp (rows and pins); branch append, CAS conflict, UpdateCommit, cleared partitions; main + branch of one table in one changeset; DropSnapshot guard and tag drop keeps branch pins; DROP BRANCH reclaim + discard queue; FF append/update/delete/new partition/no-op/diverged/race with IVM changelog shape; `plan_partition_cleanup` and discard sweep with base pins; DROP TABLE cascade. Run `cargo -q test --profile test-fast -p lakesoul-metadata --test metadata_contracts branch`.
- **PG contracts** — new `rust/postgres-lakesoul/tests/contracts/branch_contract.rs` (modelled on `snapshot_tag_contract.rs`): DDL errors/notices and SHOW BRANCHES; every name form incl. `t.branch_main`; SET/RESET/DISCARD ALL/`set_config`/prepared replan/explicit-name precedence/lazy strictness; RLS on branch reads; INSERT (plain, ON CONFLICT DO NOTHING / DO UPDATE), UPDATE, DELETE (rewrite, keyed, partition clear), TRUNCATE, COPY on non-PK, PK and range-partitioned tables with main unchanged; 40001 races; blocks (isolation main vs branch, COMMIT/ROLLBACK); FF + IVM refresh + index rebuild, 55000, non-main target; DROP BRANCH, ADD COLUMN, DROP TABLE; materialized view over a branch refused; detached job under a session branch. Run with both `LAKESOUL_IO_USE_V2_MERGE=false/true`: `cargo -q test --profile test-fast -p postgres-lakesoul --test contracts branch_contract`.
- **Unit**: branch DDL rewrite/parse, `target_reference` cases, `scan_snapshot` branch matching (`cargo -q test --profile test-fast -p postgres-lakesoul --lib`, `-p lakesoul-datafusion --lib`).
- **JVM**: extend `PinnedCleanupTest.java`, `CleanJobPinnedTest.java` with pin-snapshot rows; tests for the three fixed Spark cleaners (`nix develop .#fhs -c mvn -q ...`).
- **Python**: `test_purge.py` and a vacuum test with a pin snapshot holding `version = -1` rows.
- **Lint**: `cargo fmt --all --check`, `cargo clippy`, existing `snapshot_tag_contract`, `time_travel_contract`, `read_snapshot_contract` still pass.
