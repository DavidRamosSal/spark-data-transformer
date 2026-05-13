package data.app

import data.info.{ArgumentInfo, Constants, EnvironmentInfo, SparkInfo, UnityCatalogInfo}
import data.spark.{SparkMainLogic, SparkSessionUtils}
import org.apache.spark.sql.SparkSession

@SuppressWarnings(Array("CatchException")) // catch all exceptions
object DataTransformer extends App {
    private val logPrefix: String = Constants.logPrefix

    private val argumentInfo: ArgumentInfo  = HelperUtils.getArgumentInfo(args)
    private val envInfo: EnvironmentInfo    = HelperUtils.getEnvironmentInfo()
    private val unityInfo: UnityCatalogInfo = UnityCatalogInfo(
        envInfo.ucUrl,
        envInfo.ucTokenType,
        envInfo.ucToken,
        envInfo.ucCatalog
    )

    private val spark: SparkSession = SparkSessionUtils.getRemoteSession(
        SparkInfo(envInfo.sparkHost, envInfo.sparkPort),
        unityInfo
    )

    try {
        val check: Boolean = SparkMainLogic.main(
            spark,
            argumentInfo,
            unityInfo,
            envInfo.fullRowCount
        )

        if (!check) {
            println(
                s"${logPrefix}Problem with the data transformation process."
            )
            spark.stop()
            System.exit(1)
        }
    } catch {
        case error: Exception =>
            println(
                s"${logPrefix}Error during data transformation process: ${error.getMessage}"
            )
            error.printStackTrace()
    }

    spark.stop()
}
