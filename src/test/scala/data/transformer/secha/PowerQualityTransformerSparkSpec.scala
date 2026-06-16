package data.transformer.secha

import data.info.SchemaInfo
import data.info.secha.ElectrixInfo
import data.testsupport.SparkLocalSession
import org.apache.spark.sql.Row
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.IteratorHasAsScala

class PowerQualityTransformerSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {

    test("getData should combine main and event rows with expected mapped columns") {
        val tempDir: Path = Files.createTempDirectory("secha-transformer-test-")
        try {
            val dateString: String = "2026-05-20"
            writeMainDataCsv(tempDir.resolve(s"${dateString}_data.csv"), dateString)
            writeEventDataCsv(tempDir.resolve(s"${dateString}_event_data.csv"), dateString)

            val transformer = new PowerQualityTransformer(
                spark,
                ElectrixInfo(
                    inputPathBase = tempDir.toString,
                    schemaInfo = SchemaInfo("main", "secha")
                )
            )

            val result = transformer.getData(dateString)

            result.count() shouldBe 2L
            result.columns.toSet should contain allOf ("device_id", "timestamp", "event_id", "fhz", "pw", "p1l1")

            val rows: Seq[Row]                              = result.collect().toSeq
            val eventIdIndex: Int                           = result.schema.fieldIndex("event_id")
            val (mainRows, eventRows): (Seq[Row], Seq[Row]) = rows.partition(_.isNullAt(eventIdIndex))

            mainRows.size shouldBe 1
            eventRows.size shouldBe 1

            val mainRow: Row = mainRows.headOption
                .getOrElse(fail("Expected one main row with null event_id"))
            val eventRow: Row = eventRows.headOption
                .getOrElse(fail("Expected one event row with non-null event_id"))

            mainRow.getAs[String]("device_id") shouldBe "device_42"
            mainRow.getAs[Double]("fhz") shouldBe 50.0
            mainRow.getAs[Double]("pw") shouldBe 10.5
            Option(mainRow.getAs[Any]("p1l1")) shouldBe None

            eventRow.getAs[String]("device_id") shouldBe "device_42"
            eventRow.getAs[Long]("event_id") shouldBe 7L
            eventRow.getAs[Double]("fhz") shouldBe 49.9
            Option(eventRow.getAs[Any]("pw")) shouldBe None
            eventRow.getAs[Double]("p1l1") shouldBe 1.1

            transformer.getTableInfo("device_42").filterByMainIdentifier shouldBe true
        } finally {
            deleteRecursively(tempDir)
        }
    }

    private def writeMainDataCsv(path: Path, dateString: String): Unit = {
        val fields: Array[String] = Schemas.dataSchema.fieldNames
        val values: Array[String] = Array.fill(fields.length)("")

        setField(fields, values, "id", "1")
        setField(fields, values, "meter", "42")
        setField(fields, values, "timestamp", s"${dateString}T10:00:00Z")
        setField(fields, values, "fhz", "50.0")
        setField(fields, values, "pw", "10.5")

        val header: String = fields.mkString(",")
        val row: String    = values.mkString(",")
        writeFile(path, s"${header}\n${row}\n")
    }

    private def writeEventDataCsv(path: Path, dateString: String): Unit = {
        val fields: Array[String] = Schemas.eventDataSchema.fieldNames
        val values: Array[String] = Array.fill(fields.length)("")

        setField(fields, values, "meter", "42")
        setField(fields, values, "event_id", "7")
        setField(fields, values, "timestamp", s"${dateString}T10:00:00Z")
        setField(fields, values, "freq", "49.9")
        setField(fields, values, "P1L1", "1.1")
        setField(fields, values, "P1L2", "1.2")
        setField(fields, values, "P1L3", "1.3")
        setField(fields, values, "Q1L1", "2.1")
        setField(fields, values, "Q1L2", "2.2")
        setField(fields, values, "Q1L3", "2.3")
        setField(fields, values, "UL1", "230.0")
        setField(fields, values, "UL2", "231.0")
        setField(fields, values, "UL3", "232.0")
        setField(fields, values, "U12", "400.0")
        setField(fields, values, "U23", "401.0")
        setField(fields, values, "U31", "399.0")
        setField(fields, values, "IL1", "5.1")
        setField(fields, values, "IL2", "5.2")
        setField(fields, values, "IL3", "5.3")
        setField(fields, values, "IN", "0.1")
        setField(fields, values, "TDIL1", "0.2")
        setField(fields, values, "TDIL2", "0.3")
        setField(fields, values, "TDIL3", "0.4")
        setField(fields, values, "TDUL1", "0.5")
        setField(fields, values, "TDUL2", "0.6")
        setField(fields, values, "TDUL3", "0.7")
        setField(fields, values, "DPFL1", "0.8")
        setField(fields, values, "DPFL2", "0.9")
        setField(fields, values, "DPFL3", "1.0")
        setField(fields, values, "U2/U1", "0.01")
        setField(fields, values, "U0/U1", "0.02")

        val header: String = fields.mkString(",")
        val row: String    = values.mkString(",")
        writeFile(path, s"${header}\n${row}\n")
    }

    private def setField(
        fields: Array[String],
        values: Array[String],
        fieldName: String,
        value: String
    ): Unit = {
        val index: Int = fields.indexOf(fieldName)
        if (index >= 0) {
            values(index) = value
        }
    }

    private def writeFile(path: Path, content: String): Unit = {
        Files.writeString(path, content, StandardCharsets.UTF_8)
    }

    private def deleteRecursively(path: Path): Unit = {
        if (Files.exists(path)) {
            Files
                .walk(path)
                .iterator()
                .asScala
                .toSeq
                .sortBy(_.toString.length)
                .reverse
                .foreach(Files.deleteIfExists)
        }
    }
}
