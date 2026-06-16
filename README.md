# Spark Data Transformer

Scala application for transforming input CSV data with Spark Connect and writing results through Unity Catalog.

## Features

- Supports data transformer type `procem-power-quality`
- Supports data transformer type `secha-power-quality`
- Supports data transformer type `kempower-ev-transactions`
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

General usage:

```bash
bash run_app.sh <data-type> <date-string> <input-path> [optional arguments]
```

Arguments:

- `<data-type>`: one of `procem-power-quality`, `secha-power-quality`, `kempower-ev-transactions`
- `<date-string>`: date in `YYYY-MM-DD`; not used by `kempower-ev-transactions`
- `<input-path>`: base path to input CSV files
- `[optional arguments]`: transformer-specific extras; `<input-file-name>` is required for `kempower-ev-transactions`

Example:

```bash
bash run_app.sh procem-power-quality 2026-05-01 ./data/input ./data/metadata.json
```

Runtime behaviour:

- If JAR is missing, `run_app.sh` triggers build automatically
- Writes current run logs to `data-transformer-output.log`
- Appends all run logs to `data-transformer-history.log`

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
