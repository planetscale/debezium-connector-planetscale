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
- A change is captured when the statement selects the row before or after the change. An update that moves a row out of what the statement selects is therefore still captured, as an update, but the changes to that row that follow are not, including its delete. With a filter such as `where deleted = 0`, the update that soft-deletes a row is the last change that is captured for it.
- The statement has to be one that VStream filters support. A statement that is not supported makes the stream fail.
- Without `table.include.list`, the tables that have no override are captured as usual, including tables that are created while the connector is running.

```properties
snapshot.select.statement.overrides=my_keyspace.orders
snapshot.select.statement.overrides.my_keyspace.orders=select * from orders where created_at > '2026-01-01'
```

## Documentation

https://planetscale.com/docs/vitess/integrations/debezium#debezium-connector-for-planetscale
