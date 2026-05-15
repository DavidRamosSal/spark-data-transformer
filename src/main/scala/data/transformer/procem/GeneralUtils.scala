package data.transformer.procem

import data.app.HelperUtils
import data.info.{ArgumentInfo, Constants, SchemaInfo, TableInfo}
import data.info.procem.ProcemInfo
import data.transformer.Transformer
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, collect_list, first, lit, timestamp_millis, when}
import org.apache.spark.sql.types.{BooleanType, DoubleType, IntegerType, LongType, ShortType, StringType}

object GeneralUtils {
    val logPrefix: String = Constants.logPrefix

    val sourceColumn: String              = "device_name"
    val timestampColumn: String           = "timestamp"
    val measurementIdColumn: String       = "measurement_id"
    val measurementNameColumn: String     = "measurement_name"
    val measurementDataTypeColumn: String = "measurement_data_type"
    val valueColumn: String               = "value"

    val identifierColumns: Seq[String] =
        Seq(sourceColumn, timestampColumn)
    val completeColumn: String = "complete"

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

    def getDefaultTableInfo(
        procemInfo: ProcemInfo,
        metadataDF: DataFrame,
        sourceName: String,
        tableCreationComment: String
    ): TableInfo = {
        TableInfo(
            catalog = procemInfo.schemaInfo.catalog,
            schema = procemInfo.schemaInfo.schema,
            table = sourceName,
            comment = Some(tableCreationComment),
            identifierColumns = identifierColumns,
            valueColumns = Some(getMeasurementNames(metadataDF, sourceName)),
            completeColumn = Some(completeColumn)
        )
    }

    def printTransformerHelp(transformerName: String): Unit = {
        println(
            s"${logPrefix}ProCem ${transformerName} expects the following additional arguments: <metadata-path> (considered-ids)"
        )
        println(
            s"${logPrefix}- metadataPath: Path to the metadata file, e.g. \"s3://bucket/path/to/metadata/metadata.csv\""
        )
        print(
            s"${logPrefix}- considered-ids: A comma-separated list of IDs or ID ranges to consider, "
        )
        println(
            "e.g. \"1,5,10-100\". If not provided, all IDs in the data will be considered."
        )
    }

    def getTransformer[T <: Transformer](
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String,
        transformerName: String,
        builder: (SparkSession, ProcemInfo) => T
    ): T = {
        val expectedOtherArgsCountMin: Int = 1
        val expectedOtherArgsCountMax: Int = 2

        if (
            argumentInfo.otherArgs.length < expectedOtherArgsCountMin || argumentInfo.otherArgs.length > expectedOtherArgsCountMax
        ) {
            println(
                s"${logPrefix}Error: Invalid number of arguments for data type ${argumentInfo.dataType}"
            )
            HelperUtils.printHelp()
            printTransformerHelp(transformerName)
            System.exit(1)
        }
        val metadataPathBase: String          = argumentInfo.otherArgs(0)
        val consideredIds: Option[Seq[Range]] =
            if (argumentInfo.otherArgs.length == 2) {
                try {
                    Some(GeneralUtils.stringToRangeSequence(argumentInfo.otherArgs(1)))
                } catch {
                    case e: NumberFormatException =>
                        println(
                            s"${logPrefix}Error: Invalid format for considered IDs. Expected a comma-separated list of integers or integer ranges (e.g. \"1,5,10-100\")."
                        )
                        HelperUtils.printHelp()
                        printTransformerHelp(transformerName)
                        System.exit(1)
                        None // This will never be reached, but is needed to satisfy the return type
                }
            } else {
                None
            }

        builder(
            spark,
            ProcemInfo(
                argumentInfo.inputPathBase,
                metadataPathBase,
                consideredIds,
                SchemaInfo(catalogName, Schemas.defaultSchemaName)
            )
        )
    }

    def getMeasurementNames(metadataDF: DataFrame, sourceName: String): Seq[String] = {
        import metadataDF.sparkSession.implicits.newStringEncoder

        metadataDF
            .filter(col(sourceColumn) === sourceName)
            .select(col(measurementNameColumn))
            .as[String]
            .collect()
            .toSeq
    }

    def getData(metadataDF: DataFrame, procemInfo: ProcemInfo, dateString: String): DataFrame = {
        val spark: SparkSession = metadataDF.sparkSession

        val fullDataDF: DataFrame = spark.read
            .schema(Schemas.dataSchema)
            .option("header", false)
            .option("delimiter", "\t")
            .csv(getInputPath(procemInfo, dateString))

        val filteredDataDF: DataFrame = procemInfo.consideredIds match {
            case Some(idRanges: Seq[Range]) =>
                val idConditions: Column = idRanges
                    .foldLeft(lit(false): Column)({ (acc, range) =>
                        acc || col(measurementIdColumn)
                            .between(range.start, range.end)
                    })
                fullDataDF.filter(idConditions)
            case None => fullDataDF
        }

        getPreparedData(filteredDataDF, metadataDF)
    }

    def getSources(metadataDF: DataFrame): Seq[String] = {
        import metadataDF.sparkSession.implicits.newStringEncoder

        metadataDF
            .select(sourceColumn)
            .distinct()
            .as[String]
            .collect()
            .toSeq
    }

    private def getPreparedData(dataDF: DataFrame, metadataDF: DataFrame): DataFrame = {
        import dataDF.sparkSession.implicits.newProductEncoder

        val measurementNames: Map[String, Seq[String]] = metadataDF
            .select(sourceColumn, measurementNameColumn)
            .distinct()
            .groupBy(sourceColumn)
            .agg(
                collect_list(col(measurementNameColumn)).alias("measurement_names")
            )
            .as[(String, Seq[String])]
            .collect()
            .toMap

        val allMeasurementNames: Seq[String] = measurementNames.values.flatten.toSeq.distinct

        dataDF
            .join(metadataDF, Seq(measurementIdColumn), "inner")
            .select(
                col(sourceColumn),
                col(measurementNameColumn),
                timestamp_millis(col(timestampColumn)).alias(timestampColumn),
                when(
                    col(measurementDataTypeColumn).isin(lit("float"), lit("double")),
                    col(valueColumn).cast(DoubleType)
                )
                    .when(
                        col(measurementDataTypeColumn).isin(lit("int"), lit("uint"), lit("integer")),
                        col(valueColumn).cast(IntegerType)
                    )
                    .when(
                        col(measurementDataTypeColumn) === lit("short"),
                        col(valueColumn).cast(ShortType)
                    )
                    .when(
                        col(measurementDataTypeColumn) === lit("long"),
                        col(valueColumn).cast(LongType)
                    )
                    .when(
                        col(measurementDataTypeColumn).isin(lit("bool"), lit("boolean")),
                        col(valueColumn).cast(BooleanType)
                    )
                    .otherwise(col(valueColumn).cast(StringType))
                    .alias(valueColumn)
            )
            .groupBy(sourceColumn, timestampColumn)
            .pivot(measurementNameColumn, allMeasurementNames)
            .agg(
                first(col(valueColumn), ignoreNulls = true).alias(valueColumn)
            )
            .withColumn(
                completeColumn,
                measurementNames
                    .apply(sourceColumn)
                    .map(name => col(name).isNotNull)
                    .foldLeft(lit(true): Column)(_ && _)
            )
    }

    private def getInputPath(procemInfo: ProcemInfo, dateString: String): String = {
        s"${procemInfo.inputPathBase}/${dateString}_part_*.csv"
    }
}
