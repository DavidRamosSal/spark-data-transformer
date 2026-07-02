package data.transformer.procem

import data.info.{ArgumentInfo, SchemaInfo, TableInfo}
import data.info.procem.ProcemInfo
import data.transformer.{Transformer, TransformerHelp}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{coalesce, col, concat, get, lit, lower, split, when}
import org.apache.spark.storage.StorageLevel

class PowerQualityTransformer(
    spark: SparkSession,
    procemInfo: ProcemInfo
) extends Transformer {
    override def getData(dateString: String): DataFrame = {
        GeneralUtils.getData(metadataDF, procemInfo, dateString)
    }

    override def getSources(dateString: String): Seq[String] = {
        // dateString is not needed because all devices are written to one fixed table

        Seq(tableName)
    }

    override def getSchemaInfo(): SchemaInfo = {
        procemInfo.schemaInfo
    }

    override def getTableInfo(sourceName: String): TableInfo = {
        // sourceName is not needed because this transformer has one fixed table

        TableInfo(
            catalog = procemInfo.schemaInfo.catalog,
            schema = procemInfo.schemaInfo.schema,
            table = tableName,
            comment = Some(tableCreationComment),
            identifierColumns = GeneralUtils.identifierColumns,
            valueColumns = Some(GeneralUtils.getMeasurementNames(metadataDF)),
            completeColumn = Some(GeneralUtils.completeColumn),
            filterByMainIdentifier = false,
            columnComments = getColumnComments()
        )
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
                lower(col("datatype")).alias(GeneralUtils.measurementDataTypeColumn),
                coalesce(col("unit"), lit("")).alias(metadataUnitColumn),
                coalesce(col("description"), lit("")).alias(metadataDescriptionColumn)
            )
    }

    private def getColumnComments(): Map[String, String] = {
        metadataDF
            .select(
                col(GeneralUtils.measurementNameColumn),
                col(metadataUnitColumn),
                col(metadataDescriptionColumn)
            )
            .distinct()
            .collect()
            .groupBy(row => row.getString(0))
            .map({ case (columnName, rows) =>
                val units: String = rows
                    .map(_.getString(1))
                    .filter(_.nonEmpty)
                    .distinct
                    .sorted
                    .mkString(" | ")
                val description: String = rows
                    .map(_.getString(2))
                    .map(_.trim)
                    .filter(_.nonEmpty)
                    .distinct
                    .sorted
                    .headOption
                    .getOrElse("")

                columnName -> s"Unit: ${units}, Description: ${description}"
            })
    }

    private val tableName: String = "power_quality_measurements_procem"

    private val metadataUnitColumn: String        = "measurement_unit"
    private val metadataDescriptionColumn: String = "measurement_description"

    private val tableCreationComment: String =
        "Power quality measurements from a ProCem data source."

    private val metadataDF: DataFrame = getMetadata()
        .persist(StorageLevel.MEMORY_AND_DISK)
}

object PowerQualityTransformer extends TransformerHelp[PowerQualityTransformer] {
    val transformerName: String = "ProCem PowerQualityTransformer"

    override def requiresDate: Boolean = true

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
