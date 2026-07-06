package data.http

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.{
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MetadataBuilder,
    ShortType,
    StringType,
    StructField,
    TimestampNTZType,
    TimestampType
}
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods.{compact, parse, render}

import data.info.{Constants, TableInfo}
import data.info.UnityCatalogInfo
import sttp.client4.Request
import sttp.client4.Response

object HttpHelpers {
    private def escapeJson(value: String): String = {
        value
            .replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\b", "\\b")
            .replace("\f", "\\f")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t")
    }

    private val sparkToUcTypeMap: Map[DataType, String] = Map(
        BooleanType      -> "BOOLEAN",
        ByteType         -> "BYTE",
        ShortType        -> "SHORT",
        IntegerType      -> "INT",
        LongType         -> "LONG",
        FloatType        -> "FLOAT",
        DoubleType       -> "DOUBLE",
        DateType         -> "DATE",
        TimestampType    -> "TIMESTAMP",
        TimestampNTZType -> "TIMESTAMP_NTZ",
        StringType       -> "STRING",
        BinaryType       -> "BINARY"
    )

    private[data] def withColumnComments(
        df: DataFrame,
        columnComments: Map[String, String]
    ): DataFrame = {
        val fieldsByName: Map[String, StructField] =
            df.schema.fields.map(field => field.name -> field).toMap
        val fieldNames: Set[String] = fieldsByName.keySet
        val unknownColumns: Set[String] = columnComments.keySet -- fieldNames

        if (unknownColumns.nonEmpty) {
            throw new IllegalArgumentException(
                s"Column comments reference unknown columns: ${unknownColumns.toSeq.sorted.mkString(", ")}"
            )
        }

        columnComments.foldLeft(df)({ case (currentDF, (columnName, comment)) =>
            val updatedMetadata = new MetadataBuilder()
                .withMetadata(fieldsByName(columnName).metadata)
                .putString("comment", comment)
                .build()

            currentDF.withMetadata(columnName, updatedMetadata)
        })
    }

    private[data] def toStructFieldJson(field: StructField): String = {
        compact(
            render(
                ("name"     -> field.name) ~
                    ("type"     -> parse(field.dataType.json)) ~
                    ("nullable" -> field.nullable) ~
                    ("metadata" -> parse(field.metadata.json))
            )
        )
    }

    private[data] def getColumnInformationString(
        df: DataFrame
    ): String = {
        df.schema.fields.zipWithIndex
            .map({ case (field, index) =>
                val requiredInformation: Seq[String] = Seq(
                    s"\"name\":\"${escapeJson(field.name)}\"",
                    s"\"type_name\":\"${escapeJson(sparkToUcTypeMap.getOrElse(field.dataType, "UNKNOWN"))}\"",
                    s"\"type_text\":\"${escapeJson(field.dataType.catalogString)}\"",
                    s"\"type_json\":\"${escapeJson(toStructFieldJson(field))}\"",
                    s"\"nullable\":${field.nullable}",
                    s"\"position\":${index}",
                    "\"partition_index\":null"
                )
                val optionalInformation: Seq[String] = field
                    .getComment()
                    .map(comment => s"\"comment\":\"${escapeJson(comment)}\"")
                    .toSeq

                (requiredInformation ++ optionalInformation).mkString(
                    Constants.curlyBracketOpen,
                    Constants.comma,
                    Constants.curlyBracketClose
                )
            })
            .mkString(
                Constants.squareBracketOpen,
                Constants.comma,
                Constants.squareBracketClose
            )
    }

    def getStagingLocationPayload(table: TableInfo): String = {
        Seq(
            s"\"catalog_name\":\"${escapeJson(table.catalog)}\"",
            s"\"schema_name\":\"${escapeJson(table.schema)}\"",
            s"\"name\":\"${escapeJson(table.table)}\""
        )
            .mkString(
                Constants.curlyBracketOpen,
                Constants.comma,
                Constants.curlyBracketClose
            )
    }

    def getTableStagingLocation(
        unityCatalogInfo: UnityCatalogInfo,
        table: TableInfo
    ): String = {
        val request: Request[String] = HttpUtils.postRequest(
            getStagingLocationUrl(unityCatalogInfo.baseUrl),
            getQueryHeaders(unityCatalogInfo.tokenType, unityCatalogInfo.token),
            getStagingLocationPayload(table)
        )

        val response: Response[String] = HttpUtils.makeRequest(request)
        HttpUtils
            .getResponseAttribute(response, "staging_location")
            .getOrElse {
                throw new RuntimeException(
                    s"Failed to get staging location for table ${table.table}. Response: ${response.body}"
                )
            }
    }

    def getTablePayload(
        df: DataFrame,
        unityCatalogInfo: UnityCatalogInfo,
        table: TableInfo
    ): String = {
        val stagingLocation: String =
            getTableStagingLocation(unityCatalogInfo, table)
        val commentedDF: DataFrame =
            withColumnComments(df, table.columnComments)

        // Write the DataFrame to the staging location in Delta format to ensure the folder is created.
        commentedDF
            .limit(
                0
            ) // We only need the schema for the payload, so we can limit to 0 rows to avoid unnecessary data transfer
            .write
            .format("delta")
            .mode("overwrite")
            .save(stagingLocation)

        Seq(
            s"\"name\":\"${escapeJson(table.table)}\"",
            s"\"catalog_name\":\"${escapeJson(table.catalog)}\"",
            s"\"schema_name\":\"${escapeJson(table.schema)}\"",
            s"\"table_type\":\"MANAGED\"",
            s"\"data_source_format\":\"DELTA\"",
            s"\"columns\":${getColumnInformationString(commentedDF)}",
            s"\"storage_location\": \"${stagingLocation}\"",
            s"\"comment\":\"${escapeJson(table.comment.getOrElse(""))}\""
        )
            .mkString(
                Constants.curlyBracketOpen,
                Constants.comma,
                Constants.curlyBracketClose
            )
    }

    def getQueryHeaders(
        token_type: String,
        token: String
    ): Map[String, String] = {
        Map(
            "Authorization" -> s"${token_type} ${token}",
            "Content-Type"  -> "application/json"
        )
    }

    def getTableCreationUrl(unityBaseUrl: String): String = {
        s"${unityBaseUrl}/api/2.1/unity-catalog/tables"
    }

    def getSchemaCreationUrl(unityBaseUrl: String): String = {
        s"${unityBaseUrl}/api/2.1/unity-catalog/schemas"
    }

    def getStagingLocationUrl(unityBaseUrl: String): String = {
        s"${unityBaseUrl}/api/2.1/unity-catalog/staging-tables"
    }

    def getSchemaPayload(catalog: String, schema: String): String = {
        Seq(
            s"\"name\":\"${escapeJson(schema)}\"",
            s"\"catalog_name\":\"${escapeJson(catalog)}\""
        )
            .mkString(
                Constants.curlyBracketOpen,
                Constants.comma,
                Constants.curlyBracketClose
            )
    }
}
