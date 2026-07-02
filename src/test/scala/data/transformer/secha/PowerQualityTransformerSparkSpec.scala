package data.transformer.secha

import data.info.SchemaInfo
import data.info.secha.ElectrixInfo
import data.testsupport.SparkLocalSession
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{DataType, DoubleType, IntegerType, LongType, StringType, StructField, TimestampType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.Timestamp
import java.time.Instant
import java.util.Locale
import scala.jdk.CollectionConverters.IteratorHasAsScala

private final case class ElectrixFixtureMeasurement(
    mainColumn: String,
    eventColumn: Option[String],
    dataType: String
)

class PowerQualityTransformerSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {

    test("getData should preserve every current Electrix output column and value") {
        val measurements: Seq[ElectrixFixtureMeasurement] = readFixtureMeasurements(
            Path.of("src/main/scala/data/transformer/secha/Electrix_measurements.csv")
        )
        val metadataMainColumns: Set[String] = measurements.map(_.mainColumn).toSet
        val metadataEventColumns: Set[String] = measurements
            .flatMap(_.eventColumn)
            .map({
                case "id"       => "event_id"
                case columnName => columnName
            })
            .toSet

        withClue("The Electrix metadata fixture must describe the complete input schemas: ") {
            Schemas.dataSchema.fieldNames.toSet shouldBe metadataMainColumns
            Schemas.eventDataSchema.fieldNames.toSet shouldBe metadataEventColumns
        }

        val tempDir: Path = Files.createTempDirectory("secha-transformer-contract-test-")
        try {
            val dateString: String = "2026-05-20"
            val timestampText: String = s"${dateString}T10:00:00Z"
            val mainValues: Map[String, String] = fixtureValues(
                Schemas.dataSchema.fields,
                Map("id" -> "1", "meter" -> "42", "timestamp" -> timestampText),
                decimalSuffix = "25"
            )
            val eventValues: Map[String, String] = fixtureValues(
                Schemas.eventDataSchema.fields,
                Map("meter" -> "42", "event_id" -> "7", "timestamp" -> timestampText),
                decimalSuffix = "75"
            )

            writeCsv(
                tempDir.resolve(s"${dateString}_data.csv"),
                Schemas.dataSchema.fields,
                mainValues
            )
            writeCsv(
                tempDir.resolve(s"${dateString}_event_data.csv"),
                Schemas.eventDataSchema.fields,
                eventValues
            )

            val transformer = new PowerQualityTransformer(
                spark,
                ElectrixInfo(
                    inputPathBase = tempDir.toString,
                    schemaInfo = SchemaInfo("main", "secha")
                )
            )
            val result = transformer.getData(dateString)
            val measurementColumns: Seq[ElectrixFixtureMeasurement] = measurements.filterNot(measurement =>
                Set("meter", "id", "timestamp").contains(measurement.mainColumn)
            )
            val expectedColumns: Set[String] = measurementColumns.map(_.mainColumn).toSet ++ Set(
                "device_id",
                "timestamp",
                "event_id"
            )
            val expectedTypes: Map[String, DataType] = measurementColumns
                .map(measurement => measurement.mainColumn -> currentOutputDataType(measurement))
                .toMap ++ Map(
                "device_id" -> StringType,
                "timestamp" -> TimestampType,
                "event_id"  -> LongType
            )

            result.count() shouldBe 2L
            result.columns.toSet shouldBe expectedColumns
            result.schema.fields.map(field => field.name -> field.dataType).toMap shouldBe expectedTypes

            val rows: Seq[Row]                              = result.collect().toSeq
            val eventIdIndex: Int                           = result.schema.fieldIndex("event_id")
            val (mainRows, eventRows): (Seq[Row], Seq[Row]) = rows.partition(_.isNullAt(eventIdIndex))
            mainRows.size shouldBe 1
            eventRows.size shouldBe 1

            val expectedTimestamp: Timestamp = Timestamp.from(Instant.parse(timestampText))
            val expectedMainValues: Map[String, Option[Any]] = expectedColumns
                .map({ columnName =>
                    val expectedValue: Option[Any] = columnName match {
                        case "device_id" => Some("device_42")
                        case "timestamp" => Some(expectedTimestamp)
                        case "event_id"  => None
                        case measurementColumn =>
                            val measurement = measurementColumns
                                .find(_.mainColumn == measurementColumn)
                                .getOrElse(fail(s"Missing fixture measurement ${measurementColumn}"))
                            Some(
                                typedFixtureValue(
                                    currentOutputDataType(measurement),
                                    mainValues(measurementColumn)
                                )
                            )
                    }
                    columnName -> expectedValue
                })
                .toMap

            val eventMeasurementsByMainColumn: Map[String, ElectrixFixtureMeasurement] = measurementColumns
                .filter(_.eventColumn.nonEmpty)
                .map(measurement => measurement.mainColumn -> measurement)
                .toMap
            val expectedEventValues: Map[String, Option[Any]] = expectedColumns
                .map({ columnName =>
                    val expectedValue: Option[Any] = columnName match {
                        case "device_id" => Some("device_42")
                        case "timestamp" => Some(expectedTimestamp)
                        case "event_id"  => Some(7L)
                        case measurementColumn =>
                            eventMeasurementsByMainColumn
                                .get(measurementColumn)
                                .map({ measurement =>
                                    val eventColumn: String = measurement.eventColumn.getOrElse(
                                        fail(s"Missing event column for ${measurementColumn}")
                                    )
                                    typedFixtureValue(
                                        currentOutputDataType(measurement),
                                        eventValues(eventColumn)
                                    )
                                })
                    }
                    columnName -> expectedValue
                })
                .toMap

            val mainRow: Row = mainRows.headOption.getOrElse(fail("Expected one main row"))
            val eventRow: Row = eventRows.headOption.getOrElse(fail("Expected one event row"))
            assertRowValues(mainRow, expectedMainValues)
            assertRowValues(eventRow, expectedEventValues)
        } finally {
            deleteRecursively(tempDir)
        }
    }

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

            transformer.getSources(dateString) shouldBe Seq("power_quality_measurements_electrix")
            val tableInfo = transformer.getTableInfo("power_quality_measurements_electrix")
            tableInfo.table shouldBe "power_quality_measurements_electrix"
            tableInfo.filterByMainIdentifier shouldBe false
            tableInfo.columnComments.keySet shouldBe result.columns.toSet
            tableInfo.columnComments("fhz") shouldBe
                "Unit: Hz, Explanation: fundamental power line frequency"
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

    private def readFixtureMeasurements(metadataPath: Path): Seq[ElectrixFixtureMeasurement] = {
        Files
            .readAllLines(metadataPath, StandardCharsets.UTF_8)
            .toArray(new Array[String](0))
            .toSeq
            .drop(1)
            .map(_.split(";", -1))
            .map(fields =>
                ElectrixFixtureMeasurement(
                    mainColumn = fields(0),
                    eventColumn = Option(fields(1)).filter(_.nonEmpty),
                    dataType = fields(2).toLowerCase(Locale.ROOT)
                )
            )
    }

    private def fixtureValues(
        fields: Array[StructField],
        overrides: Map[String, String],
        decimalSuffix: String
    ): Map[String, String] = {
        fields.zipWithIndex.map({ case (field, index) =>
            val generatedValue: String =
                if (field.dataType == DoubleType) {
                    s"${index + 1}.${decimalSuffix}"
                } else if (field.dataType == IntegerType || field.dataType == LongType) {
                    s"${index + 1000}"
                } else if (field.dataType == StringType) {
                    s"value_${field.name}"
                } else if (field.dataType == TimestampType) {
                    "2026-05-20T10:00:00Z"
                } else {
                    fail(s"Unsupported fixture data type ${field.dataType}")
                }
            field.name -> overrides.getOrElse(field.name, generatedValue)
        }).toMap
    }

    private def writeCsv(
        path: Path,
        fields: Array[StructField],
        values: Map[String, String]
    ): Unit = {
        val header: String = fields.map(_.name).mkString(",")
        val row: String    = fields.map(field => values(field.name)).mkString(",")
        writeFile(path, s"${header}\n${row}\n")
    }

    private def metadataDataType(dataType: String): DataType = {
        dataType match {
            case "float"  => DoubleType
            case "int"    => IntegerType
            case "string" => StringType
            case unsupported =>
                fail(s"Unsupported Electrix metadata data type ${unsupported}")
        }
    }

    private def currentOutputDataType(measurement: ElectrixFixtureMeasurement): DataType = {
        measurement.mainColumn match {
            // The metadata fixture says string, but this is IntegerType in the current transformer schema.
            case "samples" => IntegerType
            case _         => metadataDataType(measurement.dataType)
        }
    }

    private def typedFixtureValue(dataType: DataType, value: String): Any = {
        if (dataType == DoubleType) {
            value.toDouble
        } else if (dataType == IntegerType) {
            value.toInt
        } else if (dataType == StringType) {
            value
        } else {
            fail(s"Unsupported fixture data type ${dataType}")
        }
    }

    private def assertRowValues(row: Row, expectedValues: Map[String, Option[Any]]): Unit = {
        expectedValues.foreach({ case (columnName, expectedValue) =>
            withClue(s"${columnName}: ") {
                Option(row.getAs[Any](columnName)) shouldBe expectedValue
            }
        })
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
