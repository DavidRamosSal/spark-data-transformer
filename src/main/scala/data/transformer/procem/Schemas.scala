package data.transformer.procem

import data.info.Constants
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}

object Schemas {
    val defaultSchemaName: String = Constants.bronzeSchemaName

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
            StructField("active", StringType, true),
            StructField("description", StringType, true)
        )
    )

    val electricityPriceMetadataSchema: StructType = new StructType(
        Array(
            StructField("rtl_id", LongType, false),
            StructField("area", StringType, false),
            StructField("datatype", StringType, false),
            StructField("unit", StringType, false),
            StructField("name", StringType, false),
            StructField("path", StringType, true),
            StructField("device", StringType, false),
            StructField("confidential", StringType, true),
            StructField("description", StringType, true)
        )
    )

    val solarInverterMetadataSchema: StructType = new StructType(
        Array(
            StructField("rtl_id", LongType, false),
            StructField("registers", StringType, true),
            StructField("type", StringType, true),
            StructField("device", StringType, false),
            StructField("name", StringType, false),
            StructField("path", StringType, true),
            StructField("unit", StringType, false),
            StructField("count", StringType, true),
            StructField("signed", StringType, true),
            StructField("wordorder", StringType, true),
            StructField("byteorder", StringType, true),
            StructField("datatype", StringType, false),
            StructField("decimals", StringType, true),
            StructField("NaN_hex", StringType, true),
            StructField("read_once", StringType, true),
            StructField("secondary", StringType, true),
            StructField("iot_ticket", StringType, true),
            StructField("inverter", StringType, true),
            StructField("ip", StringType, true)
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
