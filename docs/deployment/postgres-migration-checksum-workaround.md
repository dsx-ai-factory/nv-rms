# How to recover from a migration checksum failure on upgrade

**Goal**: Recover an RMS upgrade that fails at startup with a migration
checksum error, without losing the firmware catalog or apply history.

**Prerequisites**: A PostgreSQL-backed RMS deployment (`databaseMode` set to
`external` or `standalone`), `kubectl` access to the RMS namespace, a way to run
`psql` and `pg_dump` against the RMS database, and approval from the site owner.

## Overview

After you upgrade from RMS v0.9.0-rc1 through v0.10.0-rc2 to v0.11.0-rc1 or
later, the new API server pod can fail to start and crash-loop with this error:

```text
failed to run database migrations: migration error: migration 1 was previously applied but has been modified
```

Between v0.10.0-rc2 and v0.11.0-rc1, only the license comment at the top of
`0001_rack_firmware.sql` changed. The SQL statements are identical. sqlx
checksums the whole file, so the checksum that RMS recorded in the
`_sqlx_migrations` table no longer matches the file embedded in the new image.

Every statement in migration 1 is `CREATE ... IF NOT EXISTS`. If you drop only
the `_sqlx_migrations` ledger table, RMS recreates it on the next start, runs
migration 1 as a no-op against the existing tables, and records the current
checksum. The `rack_firmware` and `rack_firmware_apply_history` tables and their
rows aren't touched.

This procedure applies only when the ledger holds the legacy checksum in the
following table. If it holds any other value, stop. Something other than a
license-header change modified the database, and this procedure isn't safe.

| RMS versions that created the database | Migration 1 checksum (SHA-384) |
| --- | --- |
| v0.9.0-rc1 through v0.10.0-rc2 (legacy, supported by this procedure) | `017c8783b8cde35eaac833b128b05248afaa4bf40b4cc28c5c39995de0e08f5667715e90c5bfa5265d703bc596f4ce67` |
| v0.11.0-rc1 and later (current) | `05ab52f2ed3687d9680231c6bb78e71711c9cd8571f48384551d74d71ba5fe5b22d444e05a0bc1bcc3c02b6122fd80e7` |

Databases created by v0.8.x releases have an extra migration and aren't covered.

Before you start:

- Get approval from the site owner. This procedure deletes the migration ledger
  table.
- Run the commands as the database role that RMS connects with. That role owns
  `_sqlx_migrations` because it created the table.
- Leave the failed rollout in place and don't run `helm rollback`. Kubernetes
  keeps the previous RMS pod running while the new pod crash-loops, so RMS stays
  available during the procedure.

## Steps

### 1. Set the namespace and database commands

The examples use the chart-managed `standalone` PostgreSQL. For an external
cluster, set `PSQL`, `PGDUMP`, and `PGRESTORE` to your site's connection
commands. The SQL is the same.

```bash
export NAMESPACE=rack-manager
export DB_NAME=<RMS_DATABASE_NAME>
export DB_USER=<RMS_DATABASE_USER>
PSQL="kubectl -n $NAMESPACE exec -i postgres-0 -- psql -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1"
PGDUMP="kubectl -n $NAMESPACE exec postgres-0 -- pg_dump -U $DB_USER -d $DB_NAME"
PGRESTORE="kubectl -n $NAMESPACE exec -i postgres-0 -- pg_restore -U $DB_USER --no-owner"
```

**Expected result**: The shell has `NAMESPACE`, `DB_NAME`, `DB_USER`, `PSQL`,
`PGDUMP`, and `PGRESTORE` defined.

### 2. Confirm the diagnosis

Find the failing pod and read its last log lines:

```bash
kubectl -n $NAMESPACE get pods -l app=rms-api-server
kubectl -n $NAMESPACE logs <FAILING_POD_NAME> -c rms-api-server --tail=5
```

Then read the migration ledger and list the tables:

```bash
$PSQL -At -c "SELECT version, success, encode(checksum, 'hex') FROM _sqlx_migrations ORDER BY version"
$PSQL -At -c "SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY 1"
```

**Expected result**: The pod log shows the error from the overview. The ledger
has one row with `success` set to `t` and the legacy checksum:

```text
1|t|017c8783b8cde35eaac833b128b05248afaa4bf40b4cc28c5c39995de0e08f5667715e90c5bfa5265d703bc596f4ce67
```

The tables include `_sqlx_migrations`, `rack_firmware`, and
`rack_firmware_apply_history`. If the checksum or the row count differs, stop.

### 3. Back up the database and record row counts

```bash
BACKUP=rms-pre-workaround-$(date +%Y%m%d-%H%M%S).dump
$PGDUMP --no-owner -Fc > "$BACKUP" && echo "pg_dump succeeded: $BACKUP"
$PSQL -At -c "SELECT 'rack_firmware', count(*) FROM rack_firmware" \
      -c "SELECT 'rack_firmware_apply_history', count(*) FROM rack_firmware_apply_history"
```

**Expected result**: The shell prints `pg_dump succeeded`, and the second command
prints one row count for each table. Save the counts for the verification.

If `pg_dump` exits with an error, the file can be non-empty but unusable. Don't
continue to step 4. Fix the error and run the backup again.

To confirm that the backup restores, restore it into a scratch database. Your
role needs permission to create databases:

```bash
SCRATCH=rms_scratch_$(date +%s)
if $PSQL -c "CREATE DATABASE $SCRATCH"; then
  $PGRESTORE -d $SCRATCH --exit-on-error < "$BACKUP" && echo "scratch restore succeeded"
  $PSQL -c "DROP DATABASE $SCRATCH"
fi
```

**Expected result**: The shell prints `CREATE DATABASE`, `scratch restore
succeeded`, and `DROP DATABASE`. The commands create a uniquely named database
and drop it only if the create succeeded, so they never touch an existing
database. If the restore fails, don't continue to step 4.

### 4. Drop the ledger table

Drop only `_sqlx_migrations`, in a transaction:

```bash
$PSQL -c "BEGIN" -c "DROP TABLE _sqlx_migrations" -c "COMMIT"
```

**Expected result**: The output shows `BEGIN`, `DROP TABLE`, and `COMMIT`. Don't
drop the database, the schema, or any `rack_firmware*` table.

### 5. Let RMS recover

The crash-looping pod retries on its own with Kubernetes back-off, so recovery
can take a few minutes. To skip the wait, delete the failing pod. The Deployment
replaces it immediately.

```bash
kubectl -n $NAMESPACE delete pod <FAILING_POD_NAME>
kubectl -n $NAMESPACE rollout status deploy/rms-api-server --timeout=5m
```

**Expected result**: The rollout completes, and Kubernetes terminates the old
pod.

## Verification

Check the pod log, the ledger, and the row counts:

```bash
kubectl -n $NAMESPACE logs deploy/rms-api-server -c rms-api-server | grep "ran migrations"
$PSQL -At -c "SELECT version, success, encode(checksum, 'hex') FROM _sqlx_migrations ORDER BY version"
$PSQL -At -c "SELECT 'rack_firmware', count(*) FROM rack_firmware" \
      -c "SELECT 'rack_firmware_apply_history', count(*) FROM rack_firmware_apply_history"
```

Confirm all of the following:

- The log shows `connected to Postgres and ran migrations`.
- The ledger has one row with `success` set to `t` and the current checksum from
  the table in the overview.
- The row counts match the counts from step 3.
- The `GetVersion` RPC reports the new version, and `ListFirmwareObjects`
  returns your firmware catalog.

Then restart the deployment one time to confirm that the ledger is stable:

```bash
kubectl -n $NAMESPACE rollout restart deploy/rms-api-server
kubectl -n $NAMESPACE rollout status deploy/rms-api-server --timeout=5m
```

## Roll back

After this procedure, RMS builds older than v0.11.0-rc1 refuse to start against
the database, because the ledger now records the current checksum. To return to
an older build, restore the backup from step 3 over the RMS database, and then
start the older image. The restore replaces the contents of every table,
including `_sqlx_migrations`, so RMS data written after the backup is lost. In a
new shell, repeat step 1 and set `BACKUP` to the path of the dump file first.

1. Record the replica count, and then stop the API server. It's the only RMS
   process that writes to the database, so RMS is unavailable until you start it
   again:

   ```bash
   REPLICAS=$(kubectl -n $NAMESPACE get deploy/rms-api-server -o jsonpath='{.spec.replicas}')
   kubectl -n $NAMESPACE scale deploy/rms-api-server --replicas=0
   kubectl -n $NAMESPACE wait --for=delete pod -l app=rms-api-server --timeout=2m
   kubectl -n $NAMESPACE get pods -l app=rms-api-server
   ```

   Continue only if the `scale` command succeeded and the last command prints
   `No resources found`. If the `wait` command reports that no resources match,
   the pods are already gone. If any API server pod remains, it can write to the
   database during the restore, so don't continue until it's gone.

1. Restore the backup. The options drop and recreate each table in the backup,
   run the restore in one transaction, and stop at the first error, so a failed
   restore changes nothing:

   ```bash
   $PGRESTORE -d $DB_NAME --clean --if-exists --single-transaction --exit-on-error < "$BACKUP" \
     && echo "restore succeeded"
   ```

1. Confirm that the shell printed `restore succeeded` and that the ledger holds
   the legacy checksum from the overview:

   ```bash
   $PSQL -At -c "SELECT version, success, encode(checksum, 'hex') FROM _sqlx_migrations ORDER BY version"
   ```

   If the restore failed or the checksum differs, don't start the older image.
   Fix the restore error and repeat step 2.

1. Set the image tag back to the older version using the same method that you
   used to upgrade, and then start the API server:

   ```bash
   kubectl -n $NAMESPACE scale deploy/rms-api-server --replicas=$REPLICAS
   kubectl -n $NAMESPACE rollout status deploy/rms-api-server --timeout=5m
   ```

## Troubleshooting

### The ledger query fails with `relation "_sqlx_migrations" does not exist`

**Symptom**: Step 2 reports that the table doesn't exist.
**Cause**: The failure isn't this checksum problem, or someone already dropped
the table.
**Solution**: Stop. Read the pod log for the actual error.

### The checksum differs from the legacy value

**Symptom**: Step 2 prints a checksum other than the legacy value, or more than
one row.
**Cause**: Something other than the license-header change modified the database
or its migrations.
**Solution**: Stop. Don't drop the table. Keep the backup and investigate the
difference.

### The drop fails with `must be owner of table _sqlx_migrations`

**Symptom**: Step 4 returns a permission error.
**Cause**: The role you connected with doesn't own the ledger table.
**Solution**: Reconnect as the role that RMS uses. Run `\dt _sqlx_migrations` in
`psql` to see the table owner.

### The new pod keeps crash-looping after the drop

**Symptom**: The replacement pod fails after you delete the failing pod.
**Cause**: The new error is different from the checksum error, or the drop
didn't commit.
**Solution**: Read the new pod log. Run the ledger query from step 2. If the
query still returns the legacy checksum, repeat step 4 and check that it printed
`COMMIT`. If the pod reports a different error, it isn't related to this
procedure.

## Tested configuration

The procedure was run with these components:

- Cluster: single-node k3s.
- Database: chart-managed PostgreSQL 16 (`databaseMode: standalone`), with RMS as
  the table owner.
- Upgrade: RMS v0.9.0-rc1 to v0.13.0-rc1.

After the drop, the failing pod recovered and the schema and data matched the
pre-upgrade state. The rollback restore command was run against a PostgreSQL 16
container, not the k3s cluster. The procedure wasn't run against an external
Zalando or CloudNativePG cluster. The SQL is the same, but confirm that the RMS
role owns `_sqlx_migrations` there before you start.

## Related

- [Upgrade](kubernetes.md#upgrade)
- [Deployment prerequisites](prerequisites.md#persistence-strategy)
