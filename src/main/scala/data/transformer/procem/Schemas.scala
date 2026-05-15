package data.transformer.procem

import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}

object Schemas {
    val defaultSchemaName: String = "procem"

    val powerQualityMetadataSchema: StructType = new StructType(
        Array(
            StructField("rtl_id", LongType, false),
            StructField("serial_number", StringType, false),
            StructField("laatuvahti_name", StringType, false),
            StructField("datatype", StringType, false),
            StructField("name", StringType, false),
            StructField("path", StringType, true),
            StructField("unit", StringType, true),
            StructField("iot_ticket", StringType, true),
            StructField("active", StringType, true)
        )
    )

    val weatherMetadataSchema: StructType = new StructType(
        Array(
            StructField("rtl_id", LongType, false),
            StructField("table", StringType, true),
            StructField("field", StringType, true),
            StructField("datatype", StringType, false),
            StructField("unit", StringType, true),
            StructField("name", StringType, false),
            StructField("path", StringType, true),
            StructField("device", StringType, false),
            StructField("iot_ticket", StringType, true)
        )
    )

    val dataSchema: StructType = new StructType(
        Array(
            StructField("measurement_id", LongType, false),
            StructField("value", StringType, false),
            StructField("timestamp", LongType, false)
        )
    )
}
