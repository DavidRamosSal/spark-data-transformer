package data.transformer.procem

import data.info.{ArgumentInfo, SchemaInfo, TableInfo}
import data.info.procem.ProcemInfo
import data.transformer.{Transformer, TransformerHelp}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, concat, lit, lower, when}
import org.apache.spark.storage.StorageLevel

class SolarInverterTransformer(
    spark: SparkSession,
    procemInfo: ProcemInfo
) extends Transformer {
    override def getData(dateString: String): DataFrame = {
        GeneralUtils.getData(metadataDF, procemInfo, dateString)
    }

    override def getSources(dateString: String): Seq[String] = {
        // dateString is not needed for ProCem source extraction

        GeneralUtils.getSources(metadataDF)
    }

    override def getSchemaInfo(): SchemaInfo = {
        procemInfo.schemaInfo
    }

    override def getTableInfo(sourceName: String): TableInfo = {
        GeneralUtils.getDefaultTableInfo(procemInfo, metadataDF, sourceName, tableCreationComment)
    }

    private def getMetadataPath(): String = procemInfo.metadataPath

    private def getMetadata(): DataFrame = {
        val metadataPath: String = getMetadataPath()
        GeneralUtils.refreshPathMetadata(spark, metadataPath)

        // Hardcoded way to interpret the metadata and extract relevant information.
        // Determines the active measurements, device names, and measurement names (including units if relevant).
        spark.read
            .schema(Schemas.solarInverterMetadataSchema)
            .option("header", true)
            .option("delimiter", ";")
            .csv(metadataPath)
            .select(
                col("rtl_id").alias(GeneralUtils.measurementIdColumn),
                col("device").alias(GeneralUtils.sourceColumn),
                lower(
                    concat(
                        col("name"),
                        when(
                            // only include the unit in the measurement in these cases
                            col("unit")
                                .isin("A", "V", "W", "VA", "VAr", "kWh"),
                            col("unit")
                        )
                            .otherwise(lit(""))
                    )
                )
                    .alias(GeneralUtils.measurementNameColumn),
                lower(col("datatype")).alias(GeneralUtils.measurementDataTypeColumn)
            )
    }

    private val tableCreationComment: String =
        "Solar power plant inverter measurements from a ProCem data source."

    private val metadataDF: DataFrame = getMetadata()
        .persist(StorageLevel.MEMORY_AND_DISK)
}

object SolarInverterTransformer extends TransformerHelp[SolarInverterTransformer] {
    val transformerName: String = "ProCem SolarInverterTransformer"

    override def requiresDate: Boolean = true

    override def printTransformerHelp(): Unit = {
        GeneralUtils.printTransformerHelp(transformerName)
    }

    override def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): SolarInverterTransformer = {
        GeneralUtils.getTransformer(
            spark,
            argumentInfo,
            catalogName,
            transformerName,
            (s, p) => new SolarInverterTransformer(s, p)
        )
    }
}
