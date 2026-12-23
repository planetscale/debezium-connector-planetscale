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

## Documentation

https://planetscale.com/docs/vitess/integrations/debezium#debezium-connector-for-planetscale
