package data.spark

import data.info.UnityCatalogInfo
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SparkSessionUtilsSpec extends AnyFunSuite with Matchers {
    test("catalog configuration registers the selected Unity Catalog name") {
        val unityCatalogInfo: UnityCatalogInfo = UnityCatalogInfo(
            baseUrl = "http://unity-catalog:8080",
            tokenType = "Bearer",
            token = "test-token",
            catalog = "analytics"
        )

        val configurations: Map[String, String] =
            SparkSessionUtils.getCatalogConfigurations(unityCatalogInfo).toMap

        configurations("spark.sql.catalog.analytics") shouldBe
            "io.unitycatalog.spark.UCSingleCatalog"
        configurations("spark.sql.catalog.analytics.uri") shouldBe
            "http://unity-catalog:8080"
        configurations("spark.sql.catalog.analytics.token") shouldBe "test-token"
        configurations("spark.sql.catalog.analytics.tokenType") shouldBe "Bearer"
        configurations("spark.sql.defaultCatalog") shouldBe "analytics"
        configurations.keySet should not contain "spark.sql.catalog.unity.uri"
    }
}
