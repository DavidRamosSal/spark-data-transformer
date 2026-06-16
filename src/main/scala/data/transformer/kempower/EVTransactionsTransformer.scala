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
            s"${logPrefix}Kempower EVTransactionsTransformer expects the following additional argument: " +
                "<input-file-name>"
        )
        println(s"${logPrefix}- input-file-name: Name of the comma-delimited CSV file with a header.")
    }

    override def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): EVTransactionsTransformer = {
        val expectedOtherArgsCount: Int = 1

        if (argumentInfo.otherArgs.length != expectedOtherArgsCount) {
            println(
                s"${logPrefix}Error: Invalid number of arguments for data type ${argumentInfo.dataType}"
            )
            HelperUtils.printHelp()
            printTransformerHelp()
            System.exit(1)
        }

        new EVTransactionsTransformer(
            spark,
            EVTransactionsInfo(
                argumentInfo.inputPathBase,
                argumentInfo.otherArgs(0),
                SchemaInfo(catalogName, Schemas.defaultSchemaName)
            )
        )
    }
}
