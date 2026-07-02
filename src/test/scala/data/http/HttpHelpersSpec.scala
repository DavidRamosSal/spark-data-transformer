package data.http

import data.info.TableInfo
import data.testsupport.SparkLocalSession
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class HttpHelpersSpec extends AnyFunSuite with Matchers with SparkLocalSession {
    private val tableInfo: TableInfo = TableInfo(
        catalog = "main\\catalog",
        schema = "schema\"name",
        table = "table\nname",
        comment = None,
        identifierColumns = Seq("id"),
        valueColumns = None,
        completeColumn = None
    )

    test("getQueryHeaders should contain authorization and json content type") {
        val headers: Map[String, String] = HttpHelpers.getQueryHeaders("Bearer", "token123")

        headers("Authorization") shouldBe "Bearer token123"
        headers("Content-Type") shouldBe "application/json"
    }

    test("url helper methods should append the expected Unity Catalog endpoints") {
        val baseUrl: String = "http://localhost:8080"

        HttpHelpers.getTableCreationUrl(baseUrl) shouldBe "http://localhost:8080/api/2.1/unity-catalog/tables"
        HttpHelpers.getSchemaCreationUrl(baseUrl) shouldBe "http://localhost:8080/api/2.1/unity-catalog/schemas"
        HttpHelpers.getStagingLocationUrl(baseUrl) shouldBe "http://localhost:8080/api/2.1/unity-catalog/staging-tables"
    }

    test("payload helper methods should produce escaped json values") {
        val schemaPayload: String  = HttpHelpers.getSchemaPayload("cat\nname", "sch\"ema")
        val stagingPayload: String = HttpHelpers.getStagingLocationPayload(tableInfo)

        schemaPayload should include("\"name\":\"sch\\\"ema\"")
        schemaPayload should include("\"catalog_name\":\"cat\\nname\"")

        stagingPayload should include("\"catalog_name\":\"main\\\\catalog\"")
        stagingPayload should include("\"schema_name\":\"schema\\\"name\"")
        stagingPayload should include("\"name\":\"table\\nname\"")
    }

    test("column payload should include and escape configured comments") {
        import spark.implicits._

        val dataFrame = Seq((1L, "value")).toDF("id", "measurement")
        val columnsPayload: String = HttpHelpers.getColumnInformationString(
            dataFrame,
            Map("measurement" -> "Unit: V, Description: line \"voltage\"\nRMS")
        )

        columnsPayload should include(
            "\"comment\":\"Unit: V, Description: line \\\"voltage\\\"\\nRMS\""
        )
        columnsPayload should not include "\"id\",\"comment\""
    }
}
