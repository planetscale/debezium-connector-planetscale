![](./docs/images/planetscale-debezium-dark.png#gh-dark-mode-only)
![](./docs/images/planetscale-debezium-light.png#gh-light-mode-only)

# Debezium Connector for PlanetScale

[![CI](https://github.com/planetscale/debezium-connector-planetscale/actions/workflows/on.push.yml/badge.svg)](https://github.com/planetscale/debezium-connector-planetscale/actions/workflows/on.push.yml)
![Java 21](https://img.shields.io/badge/Java-21-blue?style=flat&logoColor=white)
![Debezium 3.8.0.Alpha1](https://img.shields.io/badge/Debezium-3.8.0.Alpha1-blue?style=flat&logoColor=white)
[![License](https://img.shields.io/badge/license-Apache--2.0-brightgreen.svg)](https://www.apache.org/licenses/LICENSE-2.0)

This repository contains the [Debezium](https://debezium.io/) connector for PlanetScale. It is based on the [Debezium Vitess connector](https://debezium.io/documentation/reference/stable/connectors/vitess.html) and packages the PlanetScale-specific connector classes, patches, and runtime dependencies for Kafka Connect and Debezium Server.

## Build

Requires Java 21.

```bash
./gradlew build
```

The build produces the following artifacts under `debezium-planetscale/build/`:

| Modality | Artifact | Shading |
| --- | --- | --- |
| Debezium Server | `libs/planetscale-debezium-adapter-<version>.jar` | Partially |
| Debezium Server | `libs/planetscale-debezium-adapter-<version>-all.jar` | Fully |
| Kafka Connect | `connect/dist/planetscale-debezium-connector-planetscale-<version>.zip` | Partially |

## Run

Use the Debezium Server helper in [`./server`](./server).

```bash
cp server/sample-application.properties server/ps.properties
# edit server/ps.properties with your PlanetScale credentials and source settings
./gradlew build
make -C server run
```

## Connector behavior that differs from Debezium

### `snapshot.mode=initial_only`

The connector takes the snapshot with a VStream copy, and stops consuming the VStream when vtgate reports that the copy has completed on all shards.

- The rows that are copied are captured as snapshot records (`op: r`). The last record has `source.snapshot` set to `last`, and its offset has `snapshot_completed` set to `true`.
- VStream also sends the changes that are made, while the copy runs, to rows that it has already copied. They are captured as well: an insert as `op: r`, an update as `op: u` and a delete as `op: d`. Changes that are made after the copy has completed are not captured.
- No transaction metadata (`provide.transaction.metadata`), heartbeat and schema change records are sent while the copy runs.
- The task keeps running after the copy has completed, without capturing anything. Restarting it does not copy the tables again. To take a new snapshot, remove the offset of the connector or create a connector with another name.
- A connector that is restarted while the copy runs goes on with the copy, and captures rows again that it had captured before the restart. VStream resumes the table that it was copying from the last primary key in the offset, and copies every other table from the start, including the tables that were already done. A shard for which the offset has no such table is copied again from the start, because that is the offset of a shard that is done as well as of a shard between two tables. In a keyspace with more than one shard, the shards that were done are therefore copied again after a restart. With many tables or shards, most of the copy can be repeated.
- A shard that is copied again from the start only sends the rows that it has at that time. A row that was captured before the restart and deleted since does not get an `op: d` record, so it can stay behind in a sink.
- `snapshot.mode=initial_only` can't be combined with `vitess.offset.storage.per.task=true`: the task fails when it starts.

### `snapshot.select.statement.overrides`

Earlier 3.x releases of this connector accepted this property and ignored it. A configuration that already sets it behaves differently after an upgrade, so check it against the points below first.

The statement of an override is sent to Vitess as the VStream filter of its table. This is not the same as what the Debezium documentation describes for this property:

- The statement filters the changes that are streamed as well as the rows that are copied, also with `snapshot.mode=never`. Changes to rows that the statement does not select are not captured.
- A change is captured when the statement selects the row before or after the change. An update that moves a row out of what the statement selects is therefore still captured, but the changes to that row that follow are not, including its delete. With a filter such as `where deleted = 0`, the update that soft-deletes a row is the last change that is captured for it. How that update is captured depends on the Vitess version: as an update on Vitess 23 and later, and as a delete on earlier versions, which send only the row as it was before the update.
- VStream uses the columns and the `WHERE` clause of the statement. The `WHERE` clause can only hold comparisons of a column with a value (`=`, `!=`, `<`, `<=`, `>`, `>=`) and `IS NOT NULL`, joined with `AND`. Vitess 22 and later also accept `IN`, `BETWEEN` and `IS NULL`, and decimal values next to integers and strings. `OR`, `LIKE`, `NOT IN`, functions and joins are not supported. Neither are `TRUE` and `FALSE` (write `deleted = 0`, not `deleted = false`), negative numbers (`balance > -5`) and columns with their table (`orders.id > 5`).
- A statement that VStream cannot use as a filter is not always reported when the connector starts, and it can leave tables out of the snapshot. VStream copies the tables in alphabetical order. When it gets to the table of such a statement, vtgate retries the failure by itself and goes on to stream changes, without copying that table or the tables after it, including tables without an override. The connector only gets the failure at the first change to the table of the statement. It then retries it in the same way as a lost connection, by default without a limit, so it keeps restarting until the statement is fixed. Fixing the statement does not copy the tables that were left out: take a new snapshot. A connector that starts from an existing offset does not copy, and also gets the failure at the first change to that table.
- Other clauses, such as `LIMIT` and `ORDER BY`, are ignored without an error: a statement that ends in `limit 1000` copies the whole table.
- A statement that selects only some of the columns has to select every primary key column. The key of a record is built from the columns that VStream sends, so without one of them different rows get the same key, and a compacted topic or an upsert sink loses rows.
- Changing the statement of an override does not copy the table again. Rows that the new statement selects and the old one did not are captured from their next change on.
- Without `table.include.list`, the tables that have no override are captured as usual, including tables that are created while the connector is running.
- Each table in `snapshot.select.statement.overrides` needs a `snapshot.select.statement.overrides.<keyspace>.<table>` property with exactly the same name, and each such property needs its table in the list. The connector fails when it starts if the two do not match, because Debezium would otherwise ignore the override.
- An override has to be for a table in the keyspace of the connector (`vitess.keyspace`). An override for another keyspace makes the connector fail when it starts, and keyspace names are case sensitive.
- The `FROM` of the statement has to be the table of the override, without the keyspace: `select * from orders`, not `select * from my_keyspace.orders` as in the Debezium documentation. The connector fails when it starts if the statement has no `FROM`, or if the `FROM` has a keyspace or names another table.
- An override for a table that is not in the keyspace makes the connector fail when it starts, so that a misspelled table name does not leave the table captured without its filter. The table name of an override is case sensitive, also when `table.include.list` matches the table in another case. With `table.include.list`, an override for a table that exists but is not captured is ignored with a warning.

```properties
snapshot.select.statement.overrides=my_keyspace.orders
snapshot.select.statement.overrides.my_keyspace.orders=select * from orders where created_at > '2026-01-01'
```

## Documentation

https://planetscale.com/docs/vitess/integrations/debezium#debezium-connector-for-planetscale
