package data.transformer.kempower

import org.apache.spark.sql.types.{
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType
}

object Schemas {
    val defaultSchemaName: String = "kempower"

    val dataSchema: StructType = new StructType(
        Array(
            StructField("index", IntegerType, false),
            StructField("transactionId", StringType, false),
            StructField("country", StringType, false),
            StructField("EVModel", StringType, false),
            StructField("year", IntegerType, false),
            StructField("month", IntegerType, false),
            StructField("quarter", IntegerType, false),
            StructField("soc", DoubleType, false),
            StructField("tempC", DoubleType, false),
            StructField("sampleTime10sIncrement", IntegerType, false),
            StructField("weekday", StringType, false),
            StructField("avgPowerW", DoubleType, false),
            StructField("avgCurrentA", DoubleType, false),
            StructField("avgVoltageV", DoubleType, false)
        )
    )
}
