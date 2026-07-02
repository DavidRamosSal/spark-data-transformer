package data.app

import data.info.Constants
import data.info.ArgumentInfo
import data.info.EnvironmentInfo

import scala.annotation.tailrec

object HelperUtils {
    trait ExitHandler {
        def exit(code: Int): Nothing
    }

    private object SystemExitHandler extends ExitHandler {
        override def exit(code: Int): Nothing = {
            System.exit(code)
            throw new IllegalStateException("Unreachable after System.exit")
        }
    }

    val logPrefix: String = Constants.logPrefix

    @volatile private[data] var exitHandler: ExitHandler = SystemExitHandler

    private[data] def resetExitHandler(): Unit = {
        exitHandler = SystemExitHandler
    }

    def checkArgs(args: Array[String]): Unit = {
        if (args.length < 2 || args(0) == "--help") {
            printHelp()
            val exitCode: Int =
                if (args.length == 1 && args(0) == "--help") 0
                else 1
            exitHandler.exit(exitCode)
        }
    }

    def checkEnvironmentVariables(environmentInfo: EnvironmentInfo): Unit = {
        val missingEnvVars: List[String] = List(
            Constants.sparkHostEnvVar -> environmentInfo.sparkHost,
            Constants.sparkPortEnvVar -> environmentInfo.sparkPort.toString,
            Constants.ucUrlEnvVar     -> environmentInfo.ucUrl,
            Constants.ucTokenEnvVar   -> environmentInfo.ucToken,
            Constants.ucCatalogEnvVar -> environmentInfo.ucCatalog
        )
            .filter({ case (_, value) => value == null || value.isEmpty })
            .map({ case (name, _) => name })

        if (missingEnvVars.nonEmpty) {
            println(
                s"${logPrefix}Error: Missing required environment variables: ${missingEnvVars.mkString(", ")}"
            )
            HelperUtils.printHelp()
            exitHandler.exit(1)
        }
    }

    def getArgumentInfo(args: Array[String]): ArgumentInfo = {
        checkArgs(args)

        val remainingArgs: Seq[String] = args.drop(2).toIndexedSeq
        val valueOptionNames: Set[String] = Set(
            "--date",
            "--table-description",
            "--metadata-path",
            "--considered-ids",
            "--input-file-name"
        )

        def exitWithArgumentError(message: String): Nothing = {
            println(s"${logPrefix}Error: ${message}")
            printHelp()
            exitHandler.exit(1)
        }

        @tailrec
        def parseOptions(
            unprocessed: Seq[String],
            parsedOptions: Map[String, String],
            helpRequested: Boolean
        ): (Map[String, String], Boolean) = {
            unprocessed match {
                case "--help" +: tail if !helpRequested =>
                    parseOptions(tail, parsedOptions, helpRequested = true)
                case "--help" +: _ =>
                    exitWithArgumentError("Duplicate option: --help.")
                case option +: value +: tail
                    if valueOptionNames.contains(option) && !value.startsWith("--") =>
                    if (parsedOptions.contains(option)) {
                        exitWithArgumentError(s"Duplicate option: ${option}.")
                    }
                    parseOptions(tail, parsedOptions.updated(option, value), helpRequested)
                case option +: _ if valueOptionNames.contains(option) =>
                    exitWithArgumentError(s"Missing value for ${option}.")
                case option +: _ if option.startsWith("-") =>
                    exitWithArgumentError(s"Unknown option: ${option}.")
                case value +: _ =>
                    exitWithArgumentError(
                        s"Unexpected positional argument: ${value}. All arguments after <input-path> must be named options."
                    )
                case _ =>
                    (parsedOptions, helpRequested)
            }
        }

        val (parsedOptions, helpRequested) =
            parseOptions(remainingArgs, Map.empty, helpRequested = false)

        ArgumentInfo(
            dataType = args(0),
            dateString = parsedOptions.get("--date"),
            inputPathBase = args(1),
            tableDescriptionPath = parsedOptions.get("--table-description"),
            metadataPath = parsedOptions.get("--metadata-path"),
            consideredIds = parsedOptions.get("--considered-ids"),
            inputFileName = parsedOptions.get("--input-file-name"),
            helpRequested = helpRequested
        )
    }

    def getEnvironmentInfo(): EnvironmentInfo = {
        // NOTE: only checks for presence of environment variables, not their validity
        val sparkHost: String   = System.getenv(Constants.sparkHostEnvVar)
        val sparkPort: String   = System.getenv(Constants.sparkPortEnvVar)
        val ucUrl: String       = System.getenv(Constants.ucUrlEnvVar)
        val ucToken: String     = System.getenv(Constants.ucTokenEnvVar)
        val ucTokenType: String =
            System.getenv(Constants.ucTokenTypeEnvVar) match {
                case tokenType: String if tokenType != "" => tokenType
                case _                                    => Constants.defaultTokenType
            }
        val ucCatalog: String     = System.getenv(Constants.ucCatalogEnvVar)
        val fullRowCount: Boolean =
            System.getenv(Constants.verboseRowCountEnvVar) match {
                case "true"  => true
                case "false" => false
                case _       => Constants.defaultFullRowCount
            }

        val sparkPortNumber: Int = try {
            sparkPort.toInt
        } catch {
            case _: NumberFormatException =>
                println(
                    s"${logPrefix}Error: Invalid SPARK_PORT environment variable value: '${sparkPort}' is not a valid integer."
                )
                HelperUtils.printHelp()
                exitHandler.exit(1)
        }

        val envInfo: EnvironmentInfo = EnvironmentInfo(
            sparkHost = sparkHost,
            sparkPort = sparkPortNumber,
            ucUrl = ucUrl,
            ucToken = ucToken,
            ucTokenType = ucTokenType,
            ucCatalog = ucCatalog,
            fullRowCount = fullRowCount
        )

        checkEnvironmentVariables(envInfo)
        envInfo
    }

    def printHelp(): Unit = {
        println(
            s"${logPrefix}Usage: DataTransformer <data-type> <input-path> [options]"
        )
        println(
            s"${logPrefix}  <data-type> : Type of data to process, supported types:\n" +
                Constants.supportedTypes
                    .map(dataType => s"${logPrefix}    - ${dataType}")
                    .mkString("\n")
        )
        println(
            s"${logPrefix}  --date <YYYY-MM-DD> : Required only by connectors whose input files are partitioned by date"
        )
        println(s"${logPrefix}  <input-path>  : Spark-server-accessible path to input CSV files")
        println(
            s"${logPrefix}  --table-description <path> : Optional Spark-server-accessible plain-text table description; read only when a table is created"
        )
        println(
            s"${logPrefix}  --metadata-path <path> : Required metadata CSV path for ProCem connectors"
        )
        println(
            s"${logPrefix}  --considered-ids <ids> : Optional comma-separated IDs and ranges for ProCem connectors"
        )
        println(
            s"${logPrefix}  --input-file-name <name> : Required input filename for the Kempower connector"
        )
        println(s"${logPrefix}  --help : Show help for the selected data type")
        println(
            s"${logPrefix}  [options] : All arguments after <input-path> must be named options; run with <data-type> <input-path> --help for connector-specific options"
        )
        println()
        println(
            s"${logPrefix}The following environmental variables are required:"
        )
        println(
            s"${logPrefix}- SPARK_HOST : Host for Spark Connect server (e.g. '127.0.0.1')"
        )
        println(
            s"${logPrefix}- SPARK_PORT : Port for Spark Connect server (e.g. '15002')"
        )
        println(
            s"${logPrefix}- UC_URL: URL for Unity Catalog server (e.g. 'http://127.0.0.1:8080')"
        )
        println(s"${logPrefix}- UC_TOKEN : Access token for Unity Catalog")
        println(s"${logPrefix}- UC_CATALOG : Catalog name for Unity Catalog")
        println()
        println(
            s"${logPrefix}The following environment variables are optional:"
        )
        println(
            s"${logPrefix}- UC_TOKEN_TYPE : Token type for Unity Catalog authentication (default: ${Constants.defaultTokenType})"
        )
        println(
            s"${logPrefix}- VERBOSE_ROW_COUNT : Set to 'true' to display full row counts (default: ${Constants.defaultFullRowCount})"
        )
    }
}
