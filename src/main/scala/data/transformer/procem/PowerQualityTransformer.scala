package data.transformer.procem

import data.app.HelperUtils
import data.info.{ArgumentInfo, Constants, SchemaInfo, TableInfo}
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
        TableInfo(
            catalog = procemInfo.schemaInfo.catalog,
            schema = procemInfo.schemaInfo.schema,
            table = sourceName,
            comment = Some(tableCreationComment),
            identifierColumns = GeneralUtils.identifierColumns,
            valueColumns = Some(GeneralUtils.getMeasurementNames(metadataDF, sourceName)),
            completeColumn = Some(GeneralUtils.completeColumn)
        )
    }

    private def getMetadataPath(): String = {
        s"${procemInfo.metadataPath}/*.csv"
    }

    private def getMetadata(): DataFrame = {
        // Hardcoded way to interpret the metadata and extract relevant information.
        // Determines the active measurements, device names, and measurement names (including units if relevant).
        spark.read
            .schema(Schemas.powerQualityMetadataSchema)
            .option("header", true)
            .option("delimiter", ";")
            .csv(getMetadataPath())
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
                col("datatype").alias(GeneralUtils.measurementDataTypeColumn)
            )
    }

    private val tableCreationComment: String =
        "Power quality measurements from a ProCem data source."

    private val metadataDF: DataFrame = getMetadata()
        .persist(StorageLevel.MEMORY_AND_DISK)
}

object PowerQualityTransformer extends TransformerHelp {
    val logPrefix: String = Constants.logPrefix

    def printTransformerHelp(): Unit = {
        println(
            s"${logPrefix}ProCem PowerQualityTransformer expects the following additional arguments: <metadata-path> (considered-ids)"
        )
        println(
            s"${logPrefix}- metadataPath: Path to the metadata files, e.g. \"s3://bucket/path/to/metadata\""
        )
        print(
            s"${logPrefix}- considered-ids: A comma-separated list of IDs or ID ranges to consider, "
        )
        println(
            "e.g. \"1,5,10-100\". If not provided, all IDs in the data will be considered."
        )
    }

    def stringToRangeSequence(input: String): Seq[Range] = {
        input
            .split(",")
            .map({ part =>
                if (part.contains("-")) {
                    val rangeParts: Array[Int] = part
                        .split("-")
                        .map(rawPart => rawPart.trim.toInt)
                    val start: Int = rangeParts(0)
                    val end: Int   = rangeParts(1)
                    Range.inclusive(start, end)
                } else {
                    val id: Int = part.trim.toInt
                    Range.inclusive(id, id)
                }
            })
            .toSeq
    }

    def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): PowerQualityTransformer = {
        val expectedOtherArgsCountMin: Int = 1
        val expectedOtherArgsCountMax: Int = 2

        if (
            argumentInfo.otherArgs.length < expectedOtherArgsCountMin || argumentInfo.otherArgs.length > expectedOtherArgsCountMax
        ) {
            println(
                s"${logPrefix}Error: Invalid number of arguments for data type ${argumentInfo.dataType}"
            )
            HelperUtils.printHelp()
            printTransformerHelp()
            System.exit(1)
        }
        val metadataPathBase: String          = argumentInfo.otherArgs(0)
        val consideredIds: Option[Seq[Range]] =
            if (argumentInfo.otherArgs.length == 2) {
                try {
                    Some(stringToRangeSequence(argumentInfo.otherArgs(1)))
                } catch {
                    case e: NumberFormatException =>
                        println(
                            s"${logPrefix}Error: Invalid format for considered IDs. Expected a comma-separated list of integers or integer ranges (e.g. \"1,5,10-100\")."
                        )
                        HelperUtils.printHelp()
                        printTransformerHelp()
                        System.exit(1)
                        None // This will never be reached, but is needed to satisfy the return type
                }
            } else {
                None
            }

        new PowerQualityTransformer(
            spark,
            ProcemInfo(
                argumentInfo.inputPathBase,
                metadataPathBase,
                consideredIds,
                SchemaInfo(catalogName, Schemas.defaultSchemaName)
            )
        )
    }
}
