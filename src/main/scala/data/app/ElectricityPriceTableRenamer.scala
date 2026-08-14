package data.app

import data.info.{EnvironmentInfo, SparkInfo, UnityCatalogInfo}
import data.spark.SparkSessionUtils
import org.apache.spark.sql.SparkSession

/** Renames the legacy electricity-price table without copying or rewriting its data. */
object ElectricityPriceTableRenamer {
    private val SchemaName: String    = "bronze"
    private val LegacyTableName: String = "ElectricityPrice"
    private val TargetTableName: String = "electricity_prices_procem"

    @SuppressWarnings(Array("CatchException"))
    def main(args: Array[String]): Unit = {
        if (args.nonEmpty) {
            System.err.println("Usage: ElectricityPriceTableRenamer")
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
        val sourceTable: String = fullTableName(env.ucCatalog, LegacyTableName)
        val targetTable: String = fullTableName(env.ucCatalog, TargetTableName)

        try {
            if (!spark.catalog.tableExists(sourceTable)) {
                throw new IllegalStateException(s"Source table ${sourceTable} does not exist")
            }
            if (spark.catalog.tableExists(targetTable)) {
                throw new IllegalStateException(
                    s"Target table ${targetTable} already exists; refusing to overwrite it"
                )
            }

            spark.sql(s"ALTER TABLE ${quotedTableName(env.ucCatalog, LegacyTableName)} " +
                s"RENAME TO ${quotedTableName(env.ucCatalog, TargetTableName)}")

            if (spark.catalog.tableExists(sourceTable) || !spark.catalog.tableExists(targetTable)) {
                throw new IllegalStateException(
                    s"Rename did not leave the catalog in the expected state: ${sourceTable} -> ${targetTable}"
                )
            }

            println(s"Renamed ${sourceTable} to ${targetTable}.")
        } catch {
            case error: Exception =>
                System.err.println(s"Electricity-price table rename failed: ${error.getMessage}")
                error.printStackTrace()
                System.exit(1)
        } finally {
            spark.stop()
        }
    }

    private def fullTableName(catalog: String, table: String): String = {
        s"${catalog}.${SchemaName}.${table}"
    }

    private def quotedTableName(catalog: String, table: String): String = {
        Seq(catalog, SchemaName, table)
            .map(identifier => s"`${identifier.replace("`", "``")}`")
            .mkString(".")
    }
}
