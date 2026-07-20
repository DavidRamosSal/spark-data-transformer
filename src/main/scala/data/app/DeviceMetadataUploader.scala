package data.app

import data.info.{EnvironmentInfo, SparkInfo, TableInfo, UnityCatalogInfo}
import data.spark.{SparkSessionUtils, SparkWriteUtils}
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Uploads the device metadata JSON to bronze.device_metadata.
  *
  * Both input paths are resolved by the Spark Connect server.
  */
object DeviceMetadataUploader {
    private val SchemaName: String = "bronze"
    private val TableName: String  = "device_metadata"

    @SuppressWarnings(Array("CatchException"))
    def main(args: Array[String]): Unit = {
        if (args.length != 2) {
            System.err.println(
                "Usage: DeviceMetadataUploader <devices.json> <description.txt>"
            )
            System.exit(1)
        }

        val env: EnvironmentInfo = HelperUtils.getEnvironmentInfo()
        val unityInfo: UnityCatalogInfo = UnityCatalogInfo(
            env.ucUrl,
            env.ucTokenType,
            env.ucToken,
            env.ucCatalog
        )
        val spark: SparkSession = SparkSessionUtils.getRemoteSession(
            SparkInfo(env.sparkHost, env.sparkPort),
            unityInfo
        )

        try {
            val devices: DataFrame = spark.read
                .option("multiLine", true)
                .json(args(0))
            val table: TableInfo = TableInfo(
                catalog = env.ucCatalog,
                schema = SchemaName,
                table = TableName,
                comment = None,
                identifierColumns = Seq("table_name", "device_identifier"),
                valueColumns = None,
                completeColumn = None,
                filterByMainIdentifier = false,
                tableDescriptionPath = Some(args(1))
            )

            if (devices.isEmpty) {
                throw new IllegalArgumentException(s"No rows found in ${args(0)}")
            }
            if (!SparkWriteUtils.createTableIfNotExists(unityInfo, table, devices)) {
                throw new RuntimeException(s"Could not create ${table.getFullName()}")
            }
            if (!SparkWriteUtils.isTableEmpty(spark, table)) {
                throw new IllegalStateException(
                    s"${table.getFullName()} already contains data; refusing to upload duplicate rows"
                )
            }
            if (!SparkWriteUtils.addNewData(devices, table, verbose = true)) {
                throw new RuntimeException(s"Could not write ${table.getFullName()}")
            }
        } catch {
            case error: Exception =>
                System.err.println(s"Device metadata upload failed: ${error.getMessage}")
                error.printStackTrace()
                System.exit(1)
        } finally {
            spark.stop()
        }
    }
}
