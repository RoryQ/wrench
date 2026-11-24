# wrench

This is a fork of https://github.com/cloudspannerecosystem/wrench with the following improvements

- Records timestamped history of applied migrations, not just the current version number.
- Supports out of order migrations. Similar to [FlywayDB](https://flywaydb.org/documentation/commandline/migrate#outOfOrder), addresses [golang-migrate/migrate/#278](https://github.com/golang-migrate/migrate/issues/278)
- Migration locking. Prevents multiple wrench processes from applying the same migration.
- Automated release builds. Each release has prebuilt binary for multiple os/arch that can be downloaded to your CI environment without requiring golang to build from source.
- Supports INSERT statements in migration DML scripts. (Not just partitioned DML)
- Custom intervals for migration sequences. Generated migration files can be numbered by 10s, 100s etc. E.g. `[00010.sql, 00020.sql, 00030.sql]` This is allows hotfixes to be inserted inbetween applied migrations.
- Export schema to discrete files. Instead of a `schema.sql` containing all the objects. If this is checked into source control this makes diff-ing more consistent as it follows a hierarchy vs moving around in a single file. e.g. `[table/table1.sql, table/table2.sql, index/index1.sql]`
- Export static data tables by specifying in a `static_data_tables.txt` or `wrench.json` file.
- Automatically upgrades tracking tables used by [cloudspannerecosystem/wrench](https://github.com/cloudspannerecosystem/wrench) or [golang-migrate/migrate](https://github.com/golang-migrate/migrate) to this version.
- Skip Versions. Flag `--skip-versions` can be set to skip migrations. Useful for working around unsupported features in the emulator during local development.
- Repair dirty migrations. If a migration fails the version is marked as dirty. Any partial changes should be reverted manually and the history cleaned
using `migrate repair`.

- Repeatable Migrations. Migrations prefixed with `R__` (case-insensitive) followed by a name (e.g. `R__create_view.sql`) will be executed whenever their content changes (detected via checksum).
  The name can contain alphanumeric characters, underscores and dashes.
  They are executed after all versioned migrations have been applied.
  **Note:** Repeatable migrations must be idempotent (e.g. `CREATE OR REPLACE VIEW`) as they may be re-executed multiple times and are not atomic with the history update.
- BigQuery Migrations. Supports running versioned and repeatable migrations against Google BigQuery datasets via `--driver bigquery` (or auto-detected when `--dataset` / `$BIGQUERY_DATASET_ID` is set), including distributed locking, out-of-order migrations, dirty repair, multi-statement SQL scripts, and `${PROJECT_ID}` / `${DATASET_ID}` / `${LOCATION}` placeholder replacement.


## Onboarding existing databases to wrench

This fork of wrench uses three additional tables for tracking migrations:
- `SchemaMigrationsHistory` for all versioned scripts applied.
- `SchemaMigrationsRepeatableHistory` for tracking repeatable migrations and their checksums.
- `SchemaMigrationsLock` to limit wrench migrations to a single invocation.

If coming from a database managed by `golang-migrate` or the `cloudspannerecosystem/wrench` then you will already have a
`SchemaMigrations` table and no work is needed. You can proceed to use this version of wrench and during the next migration
it will detect that the `SchemaMigrationsHistory` table is missing, then create and backfill the "history" data.
Subsequent `migrate up` invocations will use the history table instead of the `SchemaMigrations` table to detect unapplied
migrations.

If you have an existing database that is not controlled by any migration tools then you should export the current schema
(you can use `wrench load`) and use this as the baseline version by saving as `000001.sql` and manually creating a
`SchemaMigrations` table with a `1` entry. This will initiate the backfill process, skipping the migration for existing
databases but recreating for new databases.

### If you wish to go back to `golang-migrate` or `cloudspannerecosystem/wrench`
You can simply drop the `SchemaMigrationsHistory`, `SchemaMigrationsRepeatableHistory` and `SchemaMigrationsLock` tables as the `SchemaMigrations` will be in sync.
___

## Installation

With go 1.22 or higher:

```shell
go install github.com/roryq/wrench@latest
```

## Usage

### Prerequisite

#### Cloud Spanner

```sh
export SPANNER_PROJECT_ID=your-project-id
export SPANNER_INSTANCE_ID=your-instance-id
export SPANNER_DATABASE_ID=your-database-id
```

You can also specify project id, instance id and database id by passing them as command arguments.

#### BigQuery

```sh
export BIGQUERY_PROJECT_ID=your-project-id
export BIGQUERY_DATASET_ID=your-dataset-id
export BIGQUERY_LOCATION=US # optional (e.g. US, EU, australia-southeast1)
```

Or pass flags directly:

```sh
wrench migrate up --driver bigquery --project your-project-id --dataset your-dataset-id --location US --directory _examples/bigquery
```

Supported `wrench migrate` subcommands for BigQuery: `create`, `up`, `version`, `history`, `repair`, and `setup-lock`.
BigQuery migrations execute as full SQL scripts (supporting mixed DDL/DML and procedural blocks) and support `${PROJECT_ID}`, `${DATASET_ID}`, and `${LOCATION}` placeholders.
For local testing against [goccy/bigquery-emulator](https://github.com/goccy/bigquery-emulator), set `BIGQUERY_EMULATOR_HOST=http://localhost:9050`.

<!--usage-shell-->
```
Usage:
  wrench [command]

Available Commands:
  create        Create database with tables described in schema file
  drop          Drop database
  reset         Equivalent to drop and then create
  load          Load schema from server to file
  load-discrete Load schema from server to discrete files per object
  schema        Runs the migrations against a dockerised spanner emulator, then loads the schema and static data to disk. (Requires docker)
  apply         Apply DDL file to database
  migrate       Migrate database
  truncate      Truncate all tables without deleting a database
  help          Help about any command
  completion    Generate the autocompletion script for the specified shell

Migrate database

Usage:
  wrench migrate [command]

Available Commands:
  create      Create a set of sequential up migrations in directory
  up          Apply all or N up migrations
  version     Print current migration version
  history     Print migration version history
  setup-lock  Initialise or reset the migration lock
  repair      If a migration has failed, clean up any schema changes manually then repair the history with this command

Flags:
      --credentials-file string               Specify Credentials File
      --database string                       Cloud Spanner database name (optional. if not set, will use $SPANNER_DATABASE_ID value)
      --dataset string                        BigQuery dataset name (optional. if not set, will use $BIGQUERY_DATASET_ID or $BIGQUERY_DATASET value)
      --detect-partitioned-dml[=true|false]   Automatically detect when a migration contains only Partitioned DML statements, and apply the statements in partition-level transactions via the PartitionedDML API. (optional. if not set, will use $WRENCH_DETECT_PARTITIONED_DML or default to false)
      --directory string                      Directory that schema file placed (required)
      --driver string                         Database driver to use: spanner or bigquery (optional. if not set, uses $WRENCH_DRIVER or auto-detects from --dataset / --instance)
  -h, --help[=true|false]                     help for wrench
      --instance string                       Cloud Spanner instance name (optional. if not set, will use $SPANNER_INSTANCE_ID value)
      --location string                       BigQuery dataset/job location (optional. if not set, will use $BIGQUERY_LOCATION value)
      --lock-identifier string                Random identifier used to lock migration operations to a single wrench process. (optional. if not set then it will be generated) (default "58a4394a-19f9-4dbf-880d-20b6cf169d46")
      --output-dir string                     Output directory for schema files. Falls back to --directory if not set.
      --partitioned-dml-concurrency uint16    Set the concurrency for Partitioned-DML statements. (optional. if not set, will use $WRENCH_PARTITIONED_DML_CONCURRENCY or default to 1) (default 1)
      --project string                        GCP project id (optional. if not set, will use $SPANNER_PROJECT_ID, $BIGQUERY_PROJECT_ID or $GOOGLE_CLOUD_PROJECT value)
      --schema-file string                    Name of schema file (optional. if not set, will use default 'schema.sql' file name)
      --sequence-interval uint16              Used to generate the next migration id. Rounds up to the next interval. (optional. if not set, will use $WRENCH_SEQUENCE_INTERVAL or default to 1) (default 1)
      --static-data-tables-file string        File containing list of static data tables to track (optional)
      --stmt-timeout duration                 Set a non-default timeout for statement execution
      --verbose[=true|false]                  Used to indicate whether to output Migration information during a migration
  -v, --version[=true|false]                  version for wrench

Use "wrench [command] --help" for more information about a command.
```

## Spanner vs BigQuery Support

### CLI Commands

| Command | Cloud Spanner | BigQuery | Notes |
| :--- | :---: | :---: | :--- |
| `wrench migrate create` | Yes | Yes | Database-agnostic migration file generation. |
| `wrench migrate up [N]` | Yes | Yes | Applies versioned and repeatable migrations. |
| `wrench migrate version` | Yes | Yes | Prints the latest applied migration version. |
| `wrench migrate history` | Yes | Yes | Prints versioned and repeatable migration history. |
| `wrench migrate repair` | Yes | Yes | Removes dirty history entries and resets `SchemaMigrations`. |
| `wrench migrate setup-lock` | Yes | Yes | Initializes or resets `SchemaMigrationsLock`. |
| `wrench create` / `drop` / `reset` | Yes | No | Spanner-only (errors if `--driver bigquery` is set). |
| `wrench load` / `load-discrete` | Yes | Yes | Exports dataset objects (`table`, `view`, `materialized_view`, `function`, `table_function`, `procedure`, `search_index`) via BigQuery `INFORMATION_SCHEMA`. Static data export is Spanner-only. |
| `wrench schema` | Yes | No | Spanner emulator workflow only. |
| `wrench apply` / `truncate` | Yes | No | Spanner-only. |

### Migration Capabilities

| Capability | Cloud Spanner | BigQuery |
| :--- | :---: | :---: |
| **Versioned & out-of-order migrations** | Yes | Yes |
| **Repeatable migrations (`R__*.sql`)** | Yes | Yes |
| **Distributed migration locking** | Yes (Read-Write TX) | Yes (Conditional DML `UPDATE` + 30m lease) |
| **Dirty version detection & `repair`** | Yes | Yes |
| **Skip versions (`--skip-versions`)** | Yes | Yes |
| **Custom sequence intervals** | Yes | Yes |
| **Placeholders** | `${PROJECT_ID}`, `${INSTANCE_ID}`, `${DATABASE_ID}` | `${PROJECT_ID}`, `${DATASET_ID}`, `${LOCATION}` |
| **Mixed DDL + DML in a single file** | No | Yes (executed as a BigQuery SQL script) |
| **Procedural SQL (`BEGIN...END`, `DECLARE`, procedures)** | No | Yes (raw script mode, no semicolon splitting) |
| **Partitioned DML / Convergent DML** | Yes | N/A (BigQuery DML is natively distributed) |
| **Fast-forward DDL batching (`--ff-migrations`)** | Yes | No |
| **Proto descriptors (`--proto-descriptor-file`)** | Yes | No |
| **Legacy `golang-migrate` table upgrade** | Yes | N/A |
| **Local emulator** | `SPANNER_EMULATOR_HOST` (`make test`) | `BIGQUERY_EMULATOR_HOST` (`make test-bigquery`) |

### Programmatic Go API

Existing `pkg/core` functions (`core.MigrateUp`, `core.MigrateHistory`, `core.MigrateRepair`, `core.MigrateSetupLock`) accept `*spanner.Client` unchanged. For BigQuery (or any `core.Driver`), use the `*Driver` entrypoints:

```go
bqClient, err := bigquery.NewClient(ctx, &bigquery.Config{
	Project:  projectID,
	Dataset:  datasetID,
	Location: "US",
})
if err != nil {
	return err
}
defer bqClient.Close()

err = core.MigrateUpDriver(ctx, bqClient, "migrations",
	core.WithBigQueryPlaceholders(true, projectID, datasetID, "US"),
)
```
