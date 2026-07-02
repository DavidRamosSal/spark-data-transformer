package data.spark

import org.apache.spark.sql.SparkSession
import data.info.{SparkInfo, UnityCatalogInfo}

object SparkSessionUtils {
    private val unityCatalogPluginClass: String =
        "io.unitycatalog.spark.UCSingleCatalog"

    private[spark] def getCatalogConfigurations(
        unityCatalogInfo: UnityCatalogInfo
    ): Seq[(String, String)] = {
        val catalogConfigPrefix: String =
            s"spark.sql.catalog.${unityCatalogInfo.catalog}"

        Seq(
            catalogConfigPrefix              -> unityCatalogPluginClass,
            s"${catalogConfigPrefix}.uri"     -> unityCatalogInfo.baseUrl,
            s"${catalogConfigPrefix}.token"   -> unityCatalogInfo.token,
            s"${catalogConfigPrefix}.tokenType" -> unityCatalogInfo.tokenType,
            "spark.sql.defaultCatalog"        -> unityCatalogInfo.catalog,
            "spark.sql.debug.maxToStringFields" -> "1000"
        )
    }

    def getRemoteSession(
        sparkInfo: SparkInfo,
        unityCatalogInfo: UnityCatalogInfo
    ): SparkSession = {
        val builder: SparkSession.Builder =
            getCatalogConfigurations(unityCatalogInfo).foldLeft(
                SparkSession.builder()
            )({ case (currentBuilder, (key, value)) =>
                currentBuilder.config(key, value)
            })

        builder
            .remote(sparkInfo.getUrl())
            .getOrCreate()
    }
}
