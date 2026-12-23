# Kestra Debezium Plugin

## What

- Provides plugin components under `io.kestra.plugin`.
- Keeps the implementation focused on the integration scope exposed by this repository.

## Why

- What user problem does this solve? Teams need a reliable way to operate Debezium from orchestrated workflows instead of relying on manual console work, ad hoc scripts, or disconnected schedulers.
- Why would a team adopt this plugin in a workflow? It keeps Debezium steps in the same Kestra flow as upstream preparation, approvals, retries, notifications, and downstream systems.
- What operational/business outcome does it enable? It reduces manual handoffs and fragmented tooling while improving reliability, traceability, and delivery speed for processes that depend on Debezium.

## How

### Architecture

This is a **multi-module** plugin with 7 submodules:

- `plugin-debezium`
- `plugin-debezium-db2`
- `plugin-debezium-mongodb`
- `plugin-debezium-mysql`
- `plugin-debezium-oracle`
- `plugin-debezium-postgres`
- `plugin-debezium-sqlserver`

Infrastructure dependencies (Docker Compose services):

- `mongodb`
- `mysql`
- `oracle`
- `postgres`
- `sqlserver`

### Shadow JAR size

The root `build.gradle` removes the Kafka Connect REST stack from the runtime and test runtime classpaths, and the shared `shadowJar` block drops natives for unsupported platforms. The comments there list what is excluded and why.

`plugin-debezium-oracle` stays at about 69 MB, above the 50 MB target, on purpose:

- Infinispan, Ehcache and the libraries they bring in (about 21 MB) are Debezium's alternative LogMiner buffers. A flow can select them with `log.mining.buffer.type` in `properties`, so removing them is a breaking change.
- Kafka clients, the Debezium DDL parser and the Oracle JDBC driver are required. The Oracle XML and i18n libraries serve `XMLType` columns and non-default character sets.
- Guava is used by the bundled Protobuf utilities, and plugin classloaders are isolated, so do not count on the core to provide it.

### Key Plugin Classes

**plugin-debezium-db2:**

- `io.kestra.plugin.debezium.db2.Capture`
- `io.kestra.plugin.debezium.db2.RealtimeTrigger`
- `io.kestra.plugin.debezium.db2.Trigger`
**plugin-debezium-mongodb:**

- `io.kestra.plugin.debezium.mongodb.Capture`
- `io.kestra.plugin.debezium.mongodb.RealtimeTrigger`
- `io.kestra.plugin.debezium.mongodb.Trigger`
**plugin-debezium-mysql:**

- `io.kestra.plugin.debezium.mysql.Capture`
- `io.kestra.plugin.debezium.mysql.RealtimeTrigger`
- `io.kestra.plugin.debezium.mysql.Trigger`
**plugin-debezium-oracle:**

- `io.kestra.plugin.debezium.oracle.Capture`
- `io.kestra.plugin.debezium.oracle.RealtimeTrigger`
- `io.kestra.plugin.debezium.oracle.Trigger`
**plugin-debezium-postgres:**

- `io.kestra.plugin.debezium.postgres.Capture`
- `io.kestra.plugin.debezium.postgres.RealtimeTrigger`
- `io.kestra.plugin.debezium.postgres.Trigger`
**plugin-debezium-sqlserver:**

- `io.kestra.plugin.debezium.sqlserver.Capture`
- `io.kestra.plugin.debezium.sqlserver.RealtimeTrigger`
- `io.kestra.plugin.debezium.sqlserver.Trigger`

### Project Structure

```
plugin-debezium/
├── plugin-debezium/
│   └── src/main/java/...
├── ...                                    # Other submodules
├── build.gradle
├── settings.gradle
└── README.md
```

## References

- https://kestra.io/docs/plugin-developer-guide
- https://kestra.io/docs/plugin-developer-guide/contribution-guidelines
