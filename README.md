![](./docs/images/planetscale-debezium-dark.png#gh-dark-mode-only)
![](./docs/images/planetscale-debezium-light.png#gh-light-mode-only)

# Debezium Connector for PlanetScale

[![CI](https://github.com/planetscale/debezium-connector-planetscale/actions/workflows/on.push.yml/badge.svg)](https://github.com/planetscale/debezium-connector-planetscale/actions/workflows/on.push.yml)
![Java 21](https://img.shields.io/badge/Java-21-blue?style=flat&logoColor=white)
![Debezium 3.7.1.Final](https://img.shields.io/badge/Debezium-3.7.1.Final-blue?style=flat&logoColor=white)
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

> **Debezium Server:** 3.7.0.Final silently ignored external `connector.class` values
> ([debezium/dbz#2801](https://github.com/debezium/dbz/issues/2801)). That is fixed in
> **3.7.1.Final**, so this line works again with Debezium Server (drop the adapter jar into
> `lib/` / use `EXTRA_CONNECTOR`) as well as Kafka Connect / Confluent. Stay on
> [v3.6.3.Final-r1](https://github.com/planetscale/debezium-connector-planetscale/releases/tag/v3.6.3.Final-r1)
> only if you must remain on Server 3.6.x.

## Run

Use the Debezium Server helper in [`./server`](./server).

```bash
cp server/sample-application.properties server/ps.properties
# edit server/ps.properties with your PlanetScale credentials and source settings
./gradlew build
make -C server run
```

## Connector behavior that differs from Debezium

### `snapshot.select.statement.overrides`

The statement of an override is sent to Vitess as the VStream filter of its table. This is not the same as what the Debezium documentation describes for this property:

- The statement filters the changes that are streamed as well as the rows that are copied, also with `snapshot.mode=never`. Changes to rows that the statement does not select are not captured.
- A change is captured when the statement selects the row before or after the change. An update that moves a row out of what the statement selects is therefore still captured, but the changes to that row that follow are not, including its delete. With a filter such as `where deleted = 0`, the update that soft-deletes a row is the last change that is captured for it. How that update is captured depends on the Vitess version: as an update on Vitess 23 and later, and as a delete on earlier versions, which send only the row as it was before the update.
- VStream uses the columns and the `WHERE` clause of the statement. The `WHERE` clause can only hold comparisons of a column with a value (`=`, `!=`, `<`, `<=`, `>`, `>=`) and `IS [NOT] NULL`, joined with `AND`, plus `IN` and `BETWEEN` on Vitess 22 and later. `OR`, `LIKE`, functions and joins are not supported.
- A statement that VStream cannot use as a filter makes the stream fail. A connector that starts from an existing offset does not copy, so the failure then only shows at the first change to that table. The connector retries this failure in the same way as a lost connection, by default without a limit, so it keeps restarting without capturing anything until the statement is fixed.
- Other clauses, such as `LIMIT` and `ORDER BY`, are ignored without an error: a statement that ends in `limit 1000` copies the whole table.
- A statement that selects only some of the columns has to select every primary key column. The key of a record is built from the columns that VStream sends, so without one of them different rows get the same key, and a compacted topic or an upsert sink loses rows.
- Changing the statement of an override does not copy the table again. Rows that the new statement selects and the old one did not are captured from their next change on.
- Without `table.include.list`, the tables that have no override are captured as usual, including tables that are created while the connector is running.
- Each table in `snapshot.select.statement.overrides` needs a `snapshot.select.statement.overrides.<keyspace>.<table>` property with exactly the same name, and each such property needs its table in the list. The connector fails when it starts if the two do not match, because Debezium would otherwise ignore the override.
- An override has to be for a table in the keyspace of the connector (`vitess.keyspace`). An override for another keyspace makes the connector fail when it starts, and keyspace names are case sensitive.
- The `FROM` of the statement has to be the table of the override, without the keyspace: `select * from orders`, not `select * from my_keyspace.orders`. A statement with a keyspace makes the stream fail. A statement that selects from another table is not rejected when the rows are copied: the rows of that other table are then captured as rows of the table of the override.
- An override for a table that is not in the keyspace makes the connector fail when it starts, so that a misspelled table name does not leave the table captured without its filter. The table name of an override is case sensitive, also when `table.include.list` matches the table in another case. With `table.include.list`, an override for a table that exists but is not captured is ignored with a warning.

```properties
snapshot.select.statement.overrides=my_keyspace.orders
snapshot.select.statement.overrides.my_keyspace.orders=select * from orders where created_at > '2026-01-01'
```

## Documentation

https://planetscale.com/docs/vitess/integrations/debezium#debezium-connector-for-planetscale
