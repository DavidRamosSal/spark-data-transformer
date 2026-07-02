package data.info

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class InfoModelsSpec extends AnyFunSuite with Matchers {
    test("SchemaInfo.getFullName should return catalog.schema") {
        val schemaInfo: SchemaInfo = SchemaInfo("main", "silver")

        schemaInfo.getFullName() shouldBe "main.silver"
    }

    test("SparkInfo.getUrl should return sc://address:port") {
        val sparkInfo: SparkInfo = SparkInfo("127.0.0.1", 15002)

        sparkInfo.getUrl() shouldBe "sc://127.0.0.1:15002"
    }

    test("TableInfo helpers should return full table name and schema info") {
        val tableInfo: TableInfo = TableInfo(
            catalog = "main",
            schema = "bronze",
            table = "events",
            comment = Some("test table"),
            identifierColumns = Seq("device_name", "timestamp"),
            valueColumns = Some(Seq("value")),
            completeColumn = Some("complete")
        )

        tableInfo.getFullName() shouldBe "main.bronze.events"
        tableInfo.getSchemaInfo() shouldBe SchemaInfo("main", "bronze")
        tableInfo.filterByMainIdentifier shouldBe true
        tableInfo.tableDescriptionPath shouldBe None
        tableInfo.columnComments shouldBe empty
    }
}
