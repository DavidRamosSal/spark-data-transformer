package data.transformer.procem

import data.info.{ArgumentInfo, SchemaInfo, TableInfo}
import data.info.procem.ProcemInfo
import data.transformer.{Transformer, TransformerHelp}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, concat, get, lit, lower, split, when}
import org.apache.spark.storage.StorageLevel

class PowerQualityTransformer(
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
            .schema(Schemas.powerQualityMetadataSchema)
            .option("header", true)
            .option("delimiter", ";")
            .csv(metadataPath)
            .filter(col("active") === "x")
            .select(
                col("rtl_id").alias(GeneralUtils.measurementIdColumn),
                get(split(col("name"), "_"), lit(1)).alias(GeneralUtils.sourceColumn),
                lower(
                    concat(
                        col("laatuvahti_name"),
                        when(
                            // in these cases don't include the unit in the measurement name
                            col("unit").isNull || col("unit")
                                .isin("", "NaN", "%", "Hz"),
                            lit("")
                        )
                            .otherwise(col("unit"))
                    )
                )
                    .alias(GeneralUtils.measurementNameColumn),
                lower(col("datatype")).alias(GeneralUtils.measurementDataTypeColumn)
            )
    }

    private val tableCreationComment: String =
        "Power quality measurements from a ProCem data source."

    private val metadataDF: DataFrame = getMetadata()
        .persist(StorageLevel.MEMORY_AND_DISK)
}

object PowerQualityTransformer extends TransformerHelp[PowerQualityTransformer] {
    val transformerName: String = "ProCem PowerQualityTransformer"

    override def printTransformerHelp(): Unit = {
        GeneralUtils.printTransformerHelp(transformerName)
    }

    override def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): PowerQualityTransformer = {
        GeneralUtils.getTransformer(
            spark,
            argumentInfo,
            catalogName,
            transformerName,
            (s, p) => new PowerQualityTransformer(s, p)
        )
    }
}
