package data.http

import data.info.TableInfo
import data.testsupport.SparkLocalSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.MetadataBuilder
import org.json4s.{JArray, JString, JValue}
import org.json4s.jackson.JsonMethods.parse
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

        val comment: String = "Unit: V, Description: line \"voltage\"\nRMS"
        val dataFrame: DataFrame = Seq((1L, "value"))
            .toDF("id", "measurement")
            .withMetadata(
                "measurement",
                new MetadataBuilder().putLong("scale", 2L).build()
            )
        val commentedDataFrame: DataFrame = HttpHelpers.withColumnComments(
            dataFrame,
            Map("measurement" -> comment)
        )
        val columnsPayload: String =
            HttpHelpers.getColumnInformationString(commentedDataFrame)
        val columns: List[JValue] = parse(columnsPayload) match {
            case JArray(values) => values
            case unexpected     => fail(s"Expected a JSON array but found ${unexpected}")
        }
        val measurementColumn: JValue = columns
            .find(column => (column \ "name") == JString("measurement"))
            .getOrElse(fail("Measurement column was not serialized"))
        val typeJson: String = (measurementColumn \ "type_json") match {
            case JString(encodedField) => encodedField
            case unexpected =>
                fail(s"Expected type_json to be a string but found ${unexpected}")
        }
        val serializedField: JValue = parse(typeJson)

        (measurementColumn \ "comment") shouldBe JString(comment)
        (serializedField \ "name") shouldBe JString("measurement")
        (serializedField \ "type") shouldBe JString("string")
        (serializedField \ "metadata" \ "comment") shouldBe JString(comment)
        (serializedField \ "metadata" \ "scale").values shouldBe 2L
        commentedDataFrame.schema("measurement").metadata.getLong("scale") shouldBe 2L
        commentedDataFrame.schema("measurement").getComment() shouldBe Some(comment)
        commentedDataFrame.schema("id").getComment() shouldBe None
    }

    test("column comments should reject unknown columns") {
        val dataFrame: DataFrame = spark.range(1L).toDF("id")

        val error: IllegalArgumentException = intercept[IllegalArgumentException] {
            HttpHelpers.withColumnComments(dataFrame, Map("missing" -> "comment"))
        }

        error.getMessage should include("missing")
    }
}
