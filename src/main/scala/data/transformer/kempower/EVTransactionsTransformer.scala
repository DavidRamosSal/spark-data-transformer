package data.transformer.kempower

import data.app.HelperUtils
import data.info.{ArgumentInfo, Constants, SchemaInfo, TableInfo}
import data.info.kempower.EVTransactionsInfo
import data.transformer.{Transformer, TransformerHelp}
import org.apache.spark.sql.{DataFrame, SparkSession}

class EVTransactionsTransformer(
    spark: SparkSession,
    evTransactionsInfo: EVTransactionsInfo
) extends Transformer {
    override def getData(dateString: String): DataFrame = {
        // dateString is not needed because the input file name is provided separately

        spark.read
            .schema(Schemas.dataSchema)
            .option("header", true)
            .option("delimiter", ",")
            .csv(getInputPath())
            .drop("index")
    }

    override def getSources(dateString: String): Seq[String] = {
        // dateString is not needed because all rows are written to one fixed table

        Seq(tableName)
    }

    override def getSchemaInfo(): SchemaInfo = {
        evTransactionsInfo.schemaInfo
    }

    override def getTableInfo(sourceName: String): TableInfo = {
        // sourceName is not needed because this transformer has one fixed table

        TableInfo(
            catalog = evTransactionsInfo.schemaInfo.catalog,
            schema = evTransactionsInfo.schemaInfo.schema,
            table = tableName,
            comment = Some(tableCreationComment),
            identifierColumns = identifierColumns,
            valueColumns = Some(valueColumns),
            completeColumn = None,
            filterByMainIdentifier = false
        )
    }

    private def getInputPath(): String = {
        s"${evTransactionsInfo.inputPathBase}/${evTransactionsInfo.inputFileName}"
    }

    private val tableName: String = "ev_transactions"

    private val identifierColumns: Seq[String] =
        Seq("transactionId", "sampleTime10sIncrement")

    private val valueColumns: Seq[String] = Seq(
        "country",
        "EVModel",
        "year",
        "month",
        "quarter",
        "soc",
        "tempC",
        "weekday",
        "avgPowerW",
        "avgCurrentA",
        "avgVoltageV"
    )

    private val tableCreationComment: String =
        "EV transaction data from Kempower open dataset."
}

object EVTransactionsTransformer extends TransformerHelp[EVTransactionsTransformer] {
    val logPrefix: String = Constants.logPrefix

    override def printTransformerHelp(): Unit = {
        println(
            s"${logPrefix}Kempower EVTransactionsTransformer requires --input-file-name <name>."
        )
        println(s"${logPrefix}- --date is not used by this connector.")
        println(
            s"${logPrefix}- --input-file-name <name>: Name of the comma-delimited CSV file with a header."
        )
    }

    override def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): EVTransactionsTransformer = {
        if (argumentInfo.inputFileName.isEmpty) {
            println(
                s"${logPrefix}Error: Data type ${argumentInfo.dataType} requires --input-file-name <name>."
            )
            HelperUtils.printHelp()
            printTransformerHelp()
            System.exit(1)
        }
        val unsupportedOptions: Seq[String] = Seq(
            argumentInfo.metadataPath.map(_ => "--metadata-path"),
            argumentInfo.consideredIds.map(_ => "--considered-ids")
        ).flatten
        if (unsupportedOptions.nonEmpty) {
            println(
                s"${logPrefix}Error: Options ${unsupportedOptions.mkString(", ")} are not supported by data type ${argumentInfo.dataType}."
            )
            HelperUtils.printHelp()
            printTransformerHelp()
            System.exit(1)
        }

        new EVTransactionsTransformer(
            spark,
            EVTransactionsInfo(
                argumentInfo.inputPathBase,
                argumentInfo.inputFileName.getOrElse(""),
                SchemaInfo(catalogName, Schemas.defaultSchemaName)
            )
        )
    }
}
