package data.transformer.procem

import data.app.HelperUtils
import data.info.{ArgumentInfo, Constants, SchemaInfo, TableInfo}
import data.info.procem.ProcemInfo
import data.transformer.Transformer
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, collect_list, first, lit, timestamp_millis, when}
import org.apache.spark.sql.types.{BooleanType, DataType, DoubleType, IntegerType, LongType, ShortType, StringType}
import scala.collection.immutable.{ArraySeq, TreeSet}
import scala.collection.mutable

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

    val typeMapping: Map[String, DataType] = Map(
        "float"   -> DoubleType,
        "double"  -> DoubleType,
        "int"     -> IntegerType,
        "uint"    -> IntegerType,
        "integer" -> IntegerType,
        "short"   -> ShortType,
        "long"    -> LongType,
        "bool"    -> BooleanType,
        "boolean" -> BooleanType,
        "string"  -> StringType,
        "str"     -> StringType
    )

    @SuppressWarnings(Array("CatchException"))
    def refreshPathMetadata(spark: SparkSession, path: String): Unit = {
        try {
            spark.catalog.refreshByPath(path)
        } catch {
            case error: Exception =>
                println(
                    s"${logPrefix}Warning: Failed to refresh metadata for path ${path}. Exception message: ${error.getMessage}"
                )
        }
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
            s"${logPrefix}ProCem ${transformerName} requires --date <YYYY-MM-DD> and --metadata-path <path>."
        )
        println(
            s"${logPrefix}- --metadata-path <path>: Path to the semicolon-delimited metadata CSV file, e.g. \"s3://bucket/path/to/metadata/metadata.csv\""
        )
        print(
            s"${logPrefix}- --considered-ids <ids>: Optional comma-separated list of IDs or ID ranges to consider, "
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
        if (argumentInfo.metadataPath.isEmpty) {
            println(
                s"${logPrefix}Error: Data type ${argumentInfo.dataType} requires --metadata-path <path>."
            )
            HelperUtils.printHelp()
            printTransformerHelp(transformerName)
            System.exit(1)
        }
        if (argumentInfo.inputFileName.nonEmpty) {
            println(
                s"${logPrefix}Error: Option --input-file-name is not supported by data type ${argumentInfo.dataType}."
            )
            HelperUtils.printHelp()
            printTransformerHelp(transformerName)
            System.exit(1)
        }
        val metadataPathBase: String          = argumentInfo.metadataPath.getOrElse("")
        val consideredIds: Option[Seq[Range]] =
            argumentInfo.consideredIds.map(value => {
                try {
                    GeneralUtils.stringToRangeSequence(value)
                } catch {
                    case _: NumberFormatException =>
                        println(
                            s"${logPrefix}Error: Invalid format for considered IDs. Expected a comma-separated list of integers or integer ranges (e.g. \"1,5,10-100\")."
                        )
                        HelperUtils.printHelp()
                        printTransformerHelp(transformerName)
                        System.exit(1)
                        Seq.empty // This will never be reached, but is needed to satisfy the return type
                }
            })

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

    def getMeasurementNames(metadataDF: DataFrame): Seq[String] = {
        import metadataDF.sparkSession.implicits.newProductEncoder

        val measurementsInMetadataOrder: Seq[(String, String)] = metadataDF
            .select(col(sourceColumn), col(measurementNameColumn))
            .as[(String, String)]
            .collect()
            .toSeq

        mergeMeasurementOrders(measurementsInMetadataOrder)
    }

    private[procem] def mergeMeasurementOrders(
        measurementsInMetadataOrder: Seq[(String, String)]
    ): Seq[String] = {
        val namesInFirstSeenOrder: Seq[String] = measurementsInMetadataOrder.map(_._2).distinct
        val firstSeenIndexByName: Map[String, Int] = namesInFirstSeenOrder.zipWithIndex.toMap
        val measurementNamesBySource: Iterable[Seq[String]] = measurementsInMetadataOrder
            .groupMap(_._1)(_._2)
            .values
            .map(_.distinct)
        val orderingEdges: Set[(String, String)] = measurementNamesBySource
            .flatMap(
                _.sliding(2).collect({
                    case Seq(earlierName, laterName) => earlierName -> laterName
                })
            )
            .toSet
        val laterNamesByName: Map[String, Set[String]] = orderingEdges
            .groupMap(_._1)(_._2)
            .view
            .mapValues(_.toSet)
            .toMap
        val precedingNameCount: mutable.Map[String, Int] = mutable.Map.from(
            namesInFirstSeenOrder.map(name => name -> 0)
        )

        orderingEdges.foreach({ case (_, laterName) =>
            precedingNameCount.update(laterName, precedingNameCount(laterName) + 1)
        })

        var availableNames: TreeSet[(Int, String)] = TreeSet.from(
            precedingNameCount.collect({ case (name, 0) => firstSeenIndexByName(name) -> name })
        )
        val orderedNames: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty

        while (availableNames.nonEmpty) {
            availableNames.headOption.foreach({ case (firstSeenIndex, name) =>
                availableNames -= ((firstSeenIndex, name))
                orderedNames += name

                laterNamesByName.getOrElse(name, Set.empty).foreach(laterName => {
                    val updatedPrecedingNameCount: Int = precedingNameCount(laterName) - 1
                    precedingNameCount.update(laterName, updatedPrecedingNameCount)
                    if (updatedPrecedingNameCount == 0) {
                        availableNames += ((firstSeenIndexByName(laterName), laterName))
                    }
                })
            })
        }

        if (orderedNames.size != namesInFirstSeenOrder.size) {
            throw new IllegalArgumentException(
                "Cannot preserve metadata column order because source-specific measurement orders conflict."
            )
        }

        orderedNames.toSeq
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

        val requiredMeasurementsBySource: Map[String, Seq[String]] = metadataDF
            .select(sourceColumn, measurementNameColumn)
            .distinct()
            .groupBy(sourceColumn)
            .agg(
                collect_list(col(measurementNameColumn)).alias("measurement_names")
            )
            .as[(String, Seq[String])]
            .collect()
            .toMap

        val allMeasurementNames: Seq[String] = requiredMeasurementsBySource.values.flatten.toSeq.distinct

        val measurementTypeByName: Map[String, DataType] = metadataDF
            .select(measurementNameColumn, measurementDataTypeColumn)
            .distinct()
            .as[(String, String)]
            .collect()
            .toMap
            .map({ case (name, dataTypeName) =>
                name -> typeMapping.getOrElse(dataTypeName.trim.toLowerCase, StringType)
            })

        val completeBySourceExpr: Column = requiredMeasurementsBySource.foldLeft(lit(false): Column) {
            case (acc, (source, measurementNames)) =>
                val sourceCompleteExpr: Column = measurementNames
                    .map(name => col(name).isNotNull)
                    .foldLeft(lit(true): Column)(_ && _)
                when(col(sourceColumn) === lit(source), sourceCompleteExpr).otherwise(acc)
        }

        val pivotedDataDF: DataFrame = dataDF
            .join(metadataDF, Seq(measurementIdColumn), "inner")
            .select(
                col(sourceColumn),
                col(measurementNameColumn),
                timestamp_millis(col(timestampColumn)).alias(timestampColumn),
                col(valueColumn).cast(StringType).alias(valueColumn)
            )
            .groupBy(sourceColumn, timestampColumn)
            .pivot(measurementNameColumn, allMeasurementNames)
            .agg(
                first(col(valueColumn), ignoreNulls = true).alias(valueColumn)
            )

        val typedPivotedDataDF: DataFrame = pivotedDataDF.select(
            ArraySeq
                .unsafeWrapArray(pivotedDataDF.columns)
                .map({ columnName =>
                    measurementTypeByName
                        .get(columnName)
                        .map(sparkType => col(columnName).cast(sparkType).alias(columnName))
                        .getOrElse(col(columnName))
                }): _*
        )

        typedPivotedDataDF
            .withColumn(
                completeColumn,
                completeBySourceExpr
            )
    }

    private def getInputPath(procemInfo: ProcemInfo, dateString: String): String = {
        s"${procemInfo.inputPathBase}/${dateString}_part_*.csv"
    }
}
