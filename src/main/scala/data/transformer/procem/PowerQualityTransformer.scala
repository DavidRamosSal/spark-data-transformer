package data.transformer.procem

import data.info.TableInfo
import data.info.procem.ProcemInfo
import data.transformer.Transformer
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions.{col, concat, first, get, lit, lower, split, timestamp_millis, when}
import org.apache.spark.sql.types.DoubleType
import data.info.ArgumentInfo
import data.info.SchemaInfo
import data.app.HelperUtils
import data.info.Constants


class PowerQualityTransformer(
    spark: SparkSession,
    procemInfo: ProcemInfo,
) extends Transformer {
    import spark.implicits.newStringEncoder

    override def getData(dateString: String): DataFrame = {
        val metadataDF: DataFrame = getMetadata()

        val firstDeviceName: String = metadataDF
            .select(col(sourceColumn))
            .as[String]
            .first()

        val measurementNames: Seq[String] = metadataDF
            .filter(col(sourceColumn) === firstDeviceName)
            .select(col(measurementNameColumn))
            .as[String]
            .collect()
            .toSeq

        spark
            .read
            .schema(Schemas.dataSchema)
            .option("header", false)
            .option("delimiter", "\t")
            .csv(getInputPath(dateString))
            .join(metadataDF, Seq(measurementIdColumn))
            .select(
                col(sourceColumn),
                col(measurementNameColumn),
                timestamp_millis(col(timestampColumn)).alias(timestampColumn),
                col(valueColumn).cast(DoubleType).alias(valueColumn),  // all Marjamäki values are doubles
            )
            .groupBy(sourceColumn, timestampColumn)
            .pivot(measurementNameColumn, measurementNames)
            .agg(
                first(col(valueColumn), ignoreNulls = true).alias(valueColumn)
            )
            .withColumn(
                completeColumn,
                measurementNames
                    .map(name => col(name).isNotNull)
                    .reduce(_ && _)
            )
    }

    override def getSources(dateString: String): Seq[String] = {
        // dateString is not needed for ProCem source extraction

        getMetadata()
            .select(sourceColumn)
            .distinct()
            .as[String]
            .collect()
            .toSeq
    }

    override def getSchemaInfo(): SchemaInfo = {
        procemInfo.schemaInfo
    }

    override def getTableInfo(sourceName: String): TableInfo = {
        TableInfo(
            catalog = procemInfo.schemaInfo.catalog,
            schema = procemInfo.schemaInfo.schema,
            table = sourceName,
            comment = Some(tableCreationComment),
            identifierColumns = identifierColumns,
            completeColumn = Some(completeColumn),
        )
    }

    private def getInputPath(dateString: String): String = {
        s"${procemInfo.inputPathBase}/${dateString}_part_*.csv"
    }

    private def getMetadataPath(): String = {
        s"${procemInfo.metadataPath}/*.csv"
    }

    private def getMetadata(): DataFrame = {
        // Hardcoded way to interpret the metadata and extract relevant information.
        // Determines the active measurements, device names, and measurement names (including units if relevant).
        spark
            .read
            .schema(Schemas.powerQualityMetadataSchema)
            .option("header", true)
            .option("delimiter", ";")
            .csv(getMetadataPath())
            .filter(col("active") === "x")
            .select(
                col("rtl_id").alias(measurementIdColumn),
                get(split(col("name"), "_"), lit(1)).alias(sourceColumn),
                lower(
                    concat(
                        col("laatuvahti_name"),
                        when(
                            // in these cases don't include the unit in the measurement name
                            col("unit").isNull || col("unit").isin("", "NaN", "%", "Hz"),
                            lit("")
                        )
                            .otherwise(col("unit")),
                    )
                )
                .alias(measurementNameColumn),
            )
    }

    private val sourceColumn: String = "device_name"
    private val timestampColumn: String = "timestamp"
    private val measurementIdColumn: String = "measurement_id"
    private val measurementNameColumn: String = "measurement_name"
    private val valueColumn: String = "value"

    private val identifierColumns: Seq[String] = Seq(sourceColumn, timestampColumn)
    private val completeColumn: String = "complete"

    private val tableCreationComment: String = "Power quality measurements from a ProCem data source."
}


object PowerQualityTransformer {
    val logPrefix: String = Constants.logPrefix

    def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): PowerQualityTransformer = {
        val expectedOtherArgsCount: Int = 1

        if (argumentInfo.otherArgs.length != expectedOtherArgsCount) {
            println(s"${logPrefix}Error: Invalid number of arguments for data type ${argumentInfo.dataType}")
            HelperUtils.printHelp()
            System.exit(1)
        }
        val metadataPathBase: String = argumentInfo.otherArgs(0)

        new PowerQualityTransformer(
            spark,
            ProcemInfo(
                argumentInfo.inputPathBase,
                metadataPathBase,
                SchemaInfo(catalogName, Schemas.defaultSchemaName)
            )
        )
    }
}
