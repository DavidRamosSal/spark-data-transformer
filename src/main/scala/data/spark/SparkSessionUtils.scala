package data.spark

import org.apache.spark.sql.SparkSession
import data.info.{SparkInfo, UnityCatalogInfo}

object SparkSessionUtils {
    def getRemoteSession(
        sparkInfo: SparkInfo,
        unityCatalogInfo: UnityCatalogInfo
    ): SparkSession = {
        SparkSession
            .builder()
            .config("spark.sql.catalog.unity.uri", unityCatalogInfo.baseUrl)
            .config("spark.sql.catalog.unity.token", unityCatalogInfo.token)
            .config(
                "spark.sql.catalog.unity.tokenType",
                unityCatalogInfo.tokenType
            )
            .config("spark.sql.defaultCatalog", unityCatalogInfo.catalog)
            .config("spark.sql.debug.maxToStringFields", 1000)
            .remote(sparkInfo.getUrl())
            .getOrCreate()
    }
}
