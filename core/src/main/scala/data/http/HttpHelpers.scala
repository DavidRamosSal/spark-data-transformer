package data.http

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.{
    BinaryType, BooleanType, ByteType, DataType, DateType, DoubleType, FloatType,
    IntegerType, LongType, ShortType, StringType, TimestampNTZType, TimestampType
}
import data.info.{Constants, TableInfo}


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
        BooleanType -> "BOOLEAN",
        ByteType -> "BYTE",
        ShortType -> "SHORT",
        IntegerType -> "INT",
        LongType -> "LONG",
        FloatType -> "FLOAT",
        DoubleType -> "DOUBLE",
        DateType -> "DATE",
        TimestampType -> "TIMESTAMP",
        TimestampNTZType -> "TIMESTAMP_NTZ",
        StringType -> "STRING",
        BinaryType -> "BINARY",
    )

    private def getColumnInformationString(df: DataFrame): String = {
        df.schema.fields
            .zipWithIndex
            .map({
                case (field, index) =>
                    Seq(
                        s"\"name\":\"${escapeJson(field.name)}\"",
                        s"\"type_name\":\"${escapeJson(sparkToUcTypeMap.getOrElse(field.dataType, "UNKNOWN"))}\"",
                        s"\"type_text\":\"${escapeJson(field.dataType.catalogString)}\"",
                        s"\"type_json\":\"${escapeJson(field.dataType.json)}\"",
                        s"\"nullable\":${field.nullable}",
                        s"\"position\":${index}",
                        "\"partition_index\":null"
                    ).mkString(Constants.squareBracketOpen, Constants.comma, Constants.squareBracketClose)
            })
            .mkString(Constants.squareBracketOpen, Constants.comma, Constants.squareBracketClose)
    }

    def getTablePayload(df: DataFrame, table: TableInfo): String = {
        Seq(
            s"\"name\":\"${escapeJson(table.table)}\"",
            s"\"catalog_name\":\"${escapeJson(table.catalog)}\"",
            s"\"schema_name\":\"${escapeJson(table.schema)}\"",
            s"\"table_type\":\"MANAGED\"",
            s"\"data_source_format\":\"DELTA\"",
            s"\"columns\":${getColumnInformationString(df)}",
            s"\"comment\":\"${table.comment.getOrElse("")}\""
        )
            .mkString(Constants.curlyBracketOpen, Constants.comma, Constants.curlyBracketClose)
    }

    def getQueryHeaders(token_type: String, token: String): Map[String, String] = {
        Map(
            "Authorization" -> s"${token_type} ${token}",
            "Content-Type" -> "application/json"
        )
    }

    def getTableCreationUrl(unityBaseUrl: String): String = {
        s"${unityBaseUrl}/api/2.1/unity-catalog/tables"
    }

    def getSchemaCreationUrl(unityBaseUrl: String): String = {
        s"${unityBaseUrl}/api/2.1/unity-catalog/schemas"
    }

    def getSchemaPayload(catalog: String, schema: String): String = {
        Seq(
            s"\"name\":\"${escapeJson(schema)}\"",
            s"\"catalog_name\":\"${escapeJson(catalog)}\""
        )
            .mkString(Constants.curlyBracketOpen, Constants.comma, Constants.curlyBracketClose)
    }
}
