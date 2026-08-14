# Spark Data Transformer

Scala application for transforming input CSV data with Spark Connect and writing results through Unity Catalog.

## Features

- Connector-specific CLI validation with an optional shared date argument
- Optional creation-time table descriptions from plain-text files
- Creation-time Unity Catalog column comments for ProCem and Electrix power-quality data
- Consolidated power-quality outputs in `bronze.power_quality_measurements_procem` and
  `bronze.power_quality_measurements_electrix`
- Consolidated Nord Pool electricity prices in `bronze.electricity_prices_procem`
- Connectors for ProCem power quality, electricity prices, solar inverters, weather,
  Secha/Electrix power quality, and Kempower EV transactions
- Uses Spark Connect client (`org.apache.spark:spark-connect-client-jvm`)
- Builds an executable fat JAR via `sbt-assembly`
- Includes Scapegoat static analysis during compile

## Requirements

- Java 17 or newer
- `sbt` installed and available in `PATH`
- Running Spark Connect endpoint
- Reachable Unity Catalog endpoint

## Project Structure

- Main entry point: `data.app.DataTransformer`
- Source code: `src/main/scala/data`
- Build definition: `build.sbt`
- Build script: `compile_app.sh`
- Run script: `run_app.sh`

## Build

Build a fat JAR with assembly:

```bash
bash compile_app.sh
```

This runs:

```bash
sbt clean compile assembly
```

Output JAR path:

```text
target/scala-2.13/spark-data-transformer-0.3.1.jar
```

## Configuration

The run script loads environment variables from a local `.env` file in the repository root.

Required variables:

- `SPARK_HOST` (example: `127.0.0.1`)
- `SPARK_PORT` (example: `15002`)
- `UC_URL` (example: `http://127.0.0.1:8080`)
- `UC_TOKEN`
- `UC_CATALOG`

Optional variables:

- `UC_TOKEN_TYPE` (default: `Bearer`)
- `VERBOSE_ROW_COUNT` (`true` or `false`, default: `false`)

Template for `.env` file: `.env.template`

## Run

Usage:

```bash
bash run_app.sh <data-type> <input-path> [options]
```

Every command starts with a supported `<data-type>` and the base `<input-path>` for its
CSV files. Every subsequent argument is a named option. Connector requirements are:

- `procem-power-quality`, `procem-electricity-price`, `procem-solar-inverter`, and
  `procem-weather` require `--date <YYYY-MM-DD>` and `--metadata-path <path>`. They
  optionally accept `--considered-ids <ids>`.
- `secha-power-quality` requires `--date <YYYY-MM-DD>`.
- `kempower-ev-transactions` requires `--input-file-name <name>` and does not use
  `--date`.

`--metadata-path` identifies a semicolon-delimited ProCem metadata CSV.
`--considered-ids` accepts a comma-separated list of IDs and inclusive ranges, for
example `1,5,10-100`. `--input-file-name` is the Kempower CSV filename relative to
`<input-path>`.

All data types accept `--table-description <path>`. The file supplies the Unity Catalog
table description only when the table is first created; it does not update an existing
table. Options can appear anywhere after `<input-path>`.

Spark resolves `<input-path>`, `--metadata-path <path>`, and
`--table-description <path>` on the Spark Connect server. Each path must therefore
identify storage available to Spark, such as an object-storage URI or a directory
mounted into the server. Relative paths are relative to the server process, not the
machine running `run_app.sh`.

Examples:

```bash
bash run_app_mac.sh procem-power-quality /net/nfs/data/raw/procem/data --date 2025-03-01 --metadata-path /net/nfs/data/raw/procem/metadata/Kampusareena_Laatuvahti_measurement_IDs_extended.csv --table-description /net/nfs/data/raw/procem/metadata/procem_table_description.txt

bash run_app_mac.sh procem-electricity-price /net/nfs/data/raw/procem/data --date 2025-03-01 --metadata-path /net/nfs/data/raw/procem/metadata/NordPool_IDs.csv

bash run_app.sh secha-power-quality ./data/electrix --date 2026-05-01

bash run_app.sh kempower-ev-transactions ./data/kempower \
  --input-file-name transactions.csv
```

Runtime behaviour:

- If the JAR is missing or older than the source/build files, the run scripts trigger a
  build automatically
- Writes current run logs to `data-transformer-output.log`
- Appends all run logs to `data-transformer-history.log`

### Upload device metadata

Upload `devices.json` once to `<UC_CATALOG>.bronze.device_metadata` with the table
description from `device_metadata_description.txt`:

```bash
bash upload_device_metadata.sh
```

The script uses the same `.env`, Spark Connect, and OSS Unity Catalog creation flow as
the transformer. Optional arguments override the two input paths:

```bash
bash upload_device_metadata.sh <devices.json> <description.txt>
```

The paths are resolved by the Spark Connect server. The upload stops if the table
already contains rows, preventing accidental duplicates.

## Power-quality table layout and metadata

All ProCem devices are stored in one table and differentiated by `device_name`. All
Electrix devices are stored in one table and differentiated by `device_id`. This keeps
the connector-specific transformations intact while changing only their output routing.

When a power-quality table is first created, measurement columns receive Unity Catalog
comments in these forms:

- ProCem: `Unit: {unit}, Description: {description}`
- Electrix: `Unit: {unit}, Explanation: {explanation}`

The ProCem power-quality metadata schema accepts the added `description` column shown in
the `*_extended.csv` examples under
`src/main/scala/data/transformer/procem`. Older metadata without that final column still
loads, with an empty description. Electrix comments come from the bundled
`Electrix_measurements_extended.csv` metadata because its transformation schema is
otherwise hard-coded. Like table descriptions, column comments are applied only during
table creation; existing tables are not altered.

## Electricity-price table layout and metadata

The ProCem electricity-price transformer writes Nord Pool data to the single table
`<UC_CATALOG>.bronze.electricity_prices_procem`. Rows are identified by `device_name`
and `timestamp`; the current metadata produces one `price_FI` value column and a
`complete` flag. The `price_FI` column is stored as a double in EUR/MWh and receives the
creation-time Unity Catalog comment
`Unit: EUR/MWh, Description: Electricity Spot Price for Finland`.

The transformer uses the bundled `NordPool_IDs.csv` metadata contract. Because that
contract contains one measurement ID, `--considered-ids` is unnecessary for this data
type. As with other comments and table descriptions, the column comment is applied only
when the table is created; an existing table is not altered.

## Development

Run tests:

```bash
sbt test
```

Generate coverage report:

```bash
sbt testCoverage
```

Coverage report output:

```text
target/scala-2.13/scoverage-report/index.html
```

Run static analysis and compile:

```bash
sbt compile
```

Scapegoat reports are generated under `target/scapegoat`.

### Adding a connector

Use an existing connector as the archetype and keep source-specific behavior inside its
package:

1. Add an input/info case class under `data.info.<source>` if the connector needs
   source-specific configuration.
2. Add `Schemas.scala` and a transformer under `data.transformer.<source>`. Implement
   `getData`, `getSources`, `getSchemaInfo`, and `getTableInfo`. For one output table,
   return one fixed routing name from `getSources` and set
   `filterByMainIdentifier = false` in `TableInfo`.
3. Add a companion object extending `TransformerHelp`. Override `requiresDate` only when
   filenames are date-partitioned, validate only transformer-specific options, and
   document them in `printTransformerHelp`.
4. Put creation-time table defaults and any `columnComments` in `TableInfo`; the shared
   writer handles optional description files and the Unity Catalog payload.
5. Add the public data-type constant to `Constants.supportedTypes` and register the
   companion in `TransformerFactory.transformerRegistry`.
6. Add Spark contract tests covering input parsing, output columns/types, routing/table
   information, identifiers, and metadata comments. Document the new data type in the Run
   section above.

## VS Code Workspace

This repository includes workspace configuration in `.vscode`:

- Shared settings for Scala formatting and generated file exclusions
- Recommended extension `scala-lang.scala`
- Recommended extension `scalameta.metals`
- Predefined task `Compile App (assembly)`
- Predefined task `Run App`
- Predefined task `SBT Test`
- Predefined task `SBT Clean`

You can run tasks from VS Code via:

- Command Palette -> `Tasks: Run Task`

## Troubleshooting

- `SPARK_PORT` must be an integer.
- If Unity Catalog auth fails, check `UC_URL`, `UC_TOKEN`, and `UC_TOKEN_TYPE`.
- If Spark session startup fails, verify `SPARK_HOST` and `SPARK_PORT` match your Spark Connect server.
