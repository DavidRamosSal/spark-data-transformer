# Preserving column comments with Unity Catalog 0.4

## Purpose

This document describes how to create and register a Delta table so that column comments are visible through both:

- the Unity Catalog CLI and REST API; and
- Spark SQL commands such as `DESCRIBE TABLE EXTENDED`.

The guidance is intentionally based on required metadata invariants rather than one specific table-creation function. The application's exact creation flow may change, but both Unity Catalog metadata and Delta metadata must contain the same comments.

This workaround is relevant when the server and Spark connector cannot yet be upgraded from Unity Catalog 0.4. It applies automatically only to newly created tables. Existing tables require a separate metadata repair or recreation.

## Symptom

Unity Catalog returns a column comment:

```json
{
  "name": "freq",
  "type_text": "double",
  "type_json": "\"double\"",
  "comment": "Unit: Hz, Description: Frequency",
  "nullable": true
}
```

but Spark reports:

```text
+--------+---------+-------+
|col_name|data_type|comment|
+--------+---------+-------+
|freq    |double   |NULL   |
+--------+---------+-------+
```

The CLI and Spark are reading different representations of the table schema.

## Root cause

Unity Catalog 0.4 persists a column comment in the `ColumnInfo.comment` field. The CLI reads that field directly, so the comment is visible there.

The 0.4 Spark connector also initially creates a commented Spark `StructField` from `ColumnInfo.comment`. However, when Delta Lake is available, `UCSingleCatalog` installs `DeltaCatalog` as its delegate. Delta then resolves the table as a `DeltaTableV2`, and the effective schema used by Spark comes from the Delta transaction log. A comment that exists only in `ColumnInfo.comment` is therefore insufficient.

Spark represents a column comment in the field metadata under the key `comment`:

```json
{
  "name": "freq",
  "type": "double",
  "nullable": true,
  "metadata": {
    "comment": "Unit: Hz, Description: Frequency"
  }
}
```

Unity Catalog 0.4 table creation serialized `type_json` using only `field.dataType.json`. For `freq`, that produces only `"double"`, losing the field name, nullability, and all metadata. This behavior was corrected by Unity Catalog commit [`4c6bbaa` — Serialize Spark connector `type_json` as StructField JSON](https://github.com/unitycatalog/unitycatalog/commit/4c6bbaa1d34b8213f9402104239f3b3204e88450), included in Unity Catalog 0.5.0.

The important part of that change is not the helper method's name. It is the resulting full `StructField` representation:

```scala
private def toStructFieldJson(field: StructField): String = {
  compact(render(
    ("name" -> field.name) ~
      ("type" -> parse(field.dataType.json)) ~
      ("nullable" -> field.nullable) ~
      ("metadata" -> parse(field.metadata.json))))
}
```

See the current implementation in [`UCSingleCatalog.scala`](../../tools/unitycatalog/connectors/spark/src/main/scala/io/unitycatalog/spark/UCSingleCatalog.scala).

## Required invariants

Regardless of how table creation is implemented, the following must all be true:

1. The Spark `StructField` has `metadata.comment` before the first Delta metadata commit is written.
2. The DataFrame or schema containing that metadata is the schema used to initialize the Delta table.
3. The Unity Catalog registration request sends the comment in `ColumnInfo.comment`.
4. `ColumnInfo.type_json` contains the full `StructField` JSON, including the same metadata, rather than only the data type JSON.
5. The Delta table and Unity Catalog entry refer to the same storage location and schema.

Sending only `ColumnInfo.comment` fixes the CLI but not Spark. Sending only full `type_json` also does not repair a Delta log that was already initialized without comments.

## Implementation pattern for manual registration

The current application flow obtains a staging location, writes a zero-row Delta table there, and then posts a table registration request to Unity Catalog. If that general flow remains in use, apply the comments before the zero-row write and build the REST payload from the exact same commented schema.

### 1. Attach comments to the Spark schema

The application needs a mapping from column name to comment. Preserve existing metadata because Spark and Delta may already store other field-level keys.

```scala
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.MetadataBuilder

def withColumnComments(
    df: DataFrame,
    comments: Map[String, String]
): DataFrame = {
  comments.foldLeft(df) { case (currentDF, (columnName, comment)) =>
    require(
      currentDF.schema.fieldNames.contains(columnName),
      s"Comment references unknown column: $columnName"
    )

    val existingMetadata = currentDF.schema(columnName).metadata
    val updatedMetadata = new MetadataBuilder()
      .withMetadata(existingMetadata)
      .putString("comment", comment)
      .build()

    currentDF.withMetadata(columnName, updatedMetadata)
  }
}
```

Empty comments should normally be omitted rather than stored as empty strings. Decide explicitly how duplicate or unknown comment definitions are handled; silently ignoring them makes schema drift difficult to diagnose.

### 2. Initialize Delta using the commented schema

Use the transformed DataFrame for the initial write:

```scala
val commentedDF = withColumnComments(sourceDF, columnComments)

commentedDF
  .limit(0)
  .write
  .format("delta")
  .mode("overwrite")
  .save(stagingLocation)
```

This initial write creates the Delta `metaData.schemaString`. The schema must already contain the comments at this point. Adding comments only to the subsequent UC request is too late for the Delta log.

If the implementation initializes the table with SQL rather than `DataFrameWriter`, express the comments in the creation DDL so that the resulting Delta schema has the same metadata:

```sql
CREATE TABLE delta.`<staging-location>` (
  freq DOUBLE COMMENT 'Unit: Hz, Description: Frequency'
) USING DELTA;
```

Use one initialization mechanism, not both.

### 3. Serialize full `StructField` JSON

For every top-level field, serialize this object:

```json
{
  "name": "<field name>",
  "type": <field.dataType.json as JSON>,
  "nullable": true,
  "metadata": <field.metadata.json as JSON>
}
```

The `type` and `metadata` values are nested JSON values, not escaped strings inside the object. Only escape the completed object when inserting it into an outer manually constructed JSON string.

A Scala implementation equivalent to the UC 0.5 fix is:

```scala
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods.{compact, parse, render}

def toStructFieldJson(field: StructField): String = {
  compact(render(
    ("name" -> field.name) ~
      ("type" -> parse(field.dataType.json)) ~
      ("nullable" -> field.nullable) ~
      ("metadata" -> parse(field.metadata.json))))
}
```

If the application already uses another JSON library, use its object model instead of adding json4s. Avoid hand-building nested JSON if practical.

### 4. Populate the UC column fields from the same schema

Each UC column entry should contain both the separate `comment` field and the full `type_json` value:

```scala
def columnAttributes(field: StructField, index: Int): Seq[(String, Any)] = {
  Seq(
    "name" -> field.name,
    "type_name" -> sparkToUcTypeMap(field.dataType),
    "type_text" -> field.dataType.catalogString,
    "type_json" -> toStructFieldJson(field),
    "nullable" -> field.nullable,
    "position" -> index,
    "partition_index" -> null
  ) ++ field.getComment.map(comment => "comment" -> comment)
}
```

Adapt `partition_index`, type mapping, and JSON encoding to the current implementation. Do not replace an existing partition index with `null` if table creation now supports partitioned tables.

The final REST representation for a commented column should resemble:

```json
{
  "name": "freq",
  "type_name": "DOUBLE",
  "type_text": "double",
  "type_json": "{\"name\":\"freq\",\"type\":\"double\",\"nullable\":true,\"metadata\":{\"comment\":\"Unit: Hz, Description: Frequency\"}}",
  "nullable": true,
  "position": 2,
  "partition_index": null,
  "comment": "Unit: Hz, Description: Frequency"
}
```

### 5. Register only after Delta initialization succeeds

The recommended ordering is:

1. request the UC staging location;
2. build the commented Spark schema;
3. initialize Delta at the staging location with that schema;
4. construct the UC registration payload from the same schema;
5. register the table.

If Delta initialization fails, do not register the table. If UC registration fails after Delta initialization, treat the staging location as an incomplete creation and follow the application's cleanup or retry policy.

## Current repository location to review

At the time this document was written, the manual payload and initial Delta write were implemented in [`HttpHelpers.scala`](../../tools/spark-data-transformer/src/main/scala/data/http/HttpHelpers.scala). In particular, review any code equivalent to:

```scala
field.dataType.json
```

when it is used as the entire UC `type_json` value. That is the lossy serialization that needs to be replaced.

The DataFrame used for the initial `.format("delta").save(...)` must be the commented DataFrame rather than the original unannotated DataFrame.

Do not assume these functions or paths still exist unchanged. Search the active creation flow for:

- the staging-table request;
- the first Delta write or Delta creation DDL;
- construction of `ColumnInfo` or the `/tables` request body; and
- serialization of `type_json`.

## Existing tables

This change affects new Delta metadata only. It does not retroactively change an existing table's `_delta_log`.

For an existing UC 0.4 table, the safe options are:

- recreate the table through the corrected creation flow; or
- perform a controlled Delta schema-metadata update using a connector/version that supports catalog-coordinated alters.

Avoid editing Delta log JSON files or updating the UC database directly. Also avoid altering a catalog-managed table by raw storage path unless the operation is known to participate in the table's catalog commit protocol.

## Upgrade note

Unity Catalog 0.5.0 incorporates the full-`StructField` serialization fix in the Spark connector and introduces the UC Delta API. However, custom code that manually initializes a Delta path and manually posts `/tables` still owns its serialization logic. Upgrading UC does not automatically correct an application that continues to send data-type-only `type_json` values; UC 0.5 may instead reject that incomplete representation.

## References

- Unity Catalog fix: [`4c6bbaa` — Serialize Spark connector `type_json` as StructField JSON](https://github.com/unitycatalog/unitycatalog/commit/4c6bbaa1d34b8213f9402104239f3b3204e88450)
- Unity Catalog 0.5.0 release notes: <https://github.com/unitycatalog/unitycatalog/releases/tag/v0.5.0>
- UC Spark connector implementation: [`UCSingleCatalog.scala`](../../tools/unitycatalog/connectors/spark/src/main/scala/io/unitycatalog/spark/UCSingleCatalog.scala)
- Application table-registration implementation: [`HttpHelpers.scala`](../../tools/spark-data-transformer/src/main/scala/data/http/HttpHelpers.scala)
- Delta Lake catalog wrapper: <https://github.com/delta-io/delta/blob/v4.0.1/spark/src/main/scala/org/apache/spark/sql/delta/catalog/DeltaCatalog.scala>
- Delta Lake table implementation: <https://github.com/delta-io/delta/blob/v4.0.1/spark/src/main/scala/org/apache/spark/sql/delta/catalog/DeltaTableV2.scala>
