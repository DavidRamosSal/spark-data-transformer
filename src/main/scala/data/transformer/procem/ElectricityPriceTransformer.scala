package data.transformer.procem

import data.info.{ArgumentInfo, SchemaInfo, TableInfo}
import data.info.procem.ProcemInfo
import data.transformer.{Transformer, TransformerHelp}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, lower}
import org.apache.spark.storage.StorageLevel

class ElectricityPriceTransformer(
    spark: SparkSession,
    procemInfo: ProcemInfo
) extends Transformer {
    override def getData(dateString: String): DataFrame = {
        GeneralUtils.getData(metadataDF, procemInfo, dateString)
    }

    override def getSources(dateString: String): Seq[String] = {
        // dateString is not needed because all price data is written to one fixed table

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
            columnComments = columnComments
        )
    }

    private def getMetadataPath(): String = procemInfo.metadataPath

    private def getMetadata(): DataFrame = {
        val metadataPath: String = getMetadataPath()
        GeneralUtils.refreshPathMetadata(spark, metadataPath)

        // Hardcoded way to interpret the metadata and extract relevant information.
        spark.read
            .schema(Schemas.electricityPriceMetadataSchema)
            .option("header", true)
            .option("delimiter", ";")
            .csv(metadataPath)
            .select(
                col("rtl_id").alias(GeneralUtils.measurementIdColumn),
                col("device").alias(GeneralUtils.sourceColumn),
                col("name").alias(GeneralUtils.measurementNameColumn),
                lower(col("datatype")).alias(GeneralUtils.measurementDataTypeColumn)
            )
    }

    private val tableCreationComment: String =
        "Electricity SPOT prices from a ProCem data source."

    private val tableName: String = "electricity_prices_procem"

    private val columnComments: Map[String, String] = Map(
        "price_FI" -> "Unit: EUR/MWh, Description: Electricity Spot Price for Finland"
    )

    private val metadataDF: DataFrame = getMetadata()
        .persist(StorageLevel.MEMORY_AND_DISK)
}

object ElectricityPriceTransformer extends TransformerHelp[ElectricityPriceTransformer] {
    val transformerName: String = "ProCem ElectricityPrice"

    override def requiresDate: Boolean = true

    override def printTransformerHelp(): Unit = {
        GeneralUtils.printTransformerHelp(transformerName)
    }

    override def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): ElectricityPriceTransformer = {
        GeneralUtils.getTransformer(
            spark,
            argumentInfo,
            catalogName,
            transformerName,
            (s, p) => new ElectricityPriceTransformer(s, p)
        )
    }
}
