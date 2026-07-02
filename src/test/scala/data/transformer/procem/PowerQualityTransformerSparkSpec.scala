package data.transformer.procem

import data.info.SchemaInfo
import data.info.procem.ProcemInfo
import data.testsupport.SparkLocalSession
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{BooleanType, DoubleType, StringType, TimestampType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.Timestamp
import java.util.Locale
import scala.jdk.CollectionConverters.IteratorHasAsScala

private final case class ProcemFixtureMeasurement(
    id: Long,
    source: String,
    outputColumn: String,
    dataType: String
)

class PowerQualityTransformerSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {

    private val powerQualityMetadataFixtures: Seq[Path] = Seq(
        Path.of("src/main/scala/data/transformer/procem/Kampusareena_Laatuvahti_measurement_IDs.csv"),
        Path.of("src/main/scala/data/transformer/procem/Marjamaki_measurement_IDs.csv")
    )

    powerQualityMetadataFixtures.foreach({ metadataPath =>
        test(
            s"getData should preserve every current output column and value for ${metadataPath.getFileName}"
        ) {
            val measurements: Seq[ProcemFixtureMeasurement] = readFixtureMeasurements(metadataPath)
            val duplicateOutputColumns: Map[(String, String), Seq[ProcemFixtureMeasurement]] = measurements
                .groupBy(measurement => (measurement.source, measurement.outputColumn))
                .filter({ case (_, groupedMeasurements) => groupedMeasurements.size > 1 })

            withClue("The fixture must assign each output column only once per source: ") {
                duplicateOutputColumns shouldBe empty
            }
            measurements.map(_.dataType).distinct shouldBe Seq("float")

            val tempDir: Path = Files.createTempDirectory("procem-transformer-contract-test-")
            try {
                val inputDir: Path  = Files.createDirectories(tempDir.resolve("input"))
                val timestamp: Long = 1716200000000L
                val input: String = measurements
                    .map(measurement => s"${measurement.id}\t${fixtureValue(measurement)}\t${timestamp}")
                    .mkString("", "\n", "\n")

                writeFile(inputDir.resolve("2026-05-20_part_001.csv"), input)

                val transformer = new PowerQualityTransformer(
                    spark,
                    ProcemInfo(
                        inputPathBase = inputDir.toString,
                        metadataPath = metadataPath.toString,
                        consideredIds = None,
                        schemaInfo = SchemaInfo("main", "procem")
                    )
                )

                val result = transformer.getData("2026-05-20")
                val expectedValueColumns: Set[String] = measurements.map(_.outputColumn).toSet
                val expectedColumns: Set[String] = expectedValueColumns ++ Set(
                    "device_name",
                    "timestamp",
                    "complete"
                )

                result.columns.toSet shouldBe expectedColumns
                val consolidatedValueColumns: Seq[String] = transformer
                    .getTableInfo("power_quality_measurements_procem")
                    .valueColumns
                    .getOrElse(fail("Expected explicit value columns for the consolidated table"))
                consolidatedValueColumns.toSet shouldBe expectedValueColumns
                measurements
                    .groupMap(_.source)(_.outputColumn)
                    .foreach({ case (source, sourceColumns) =>
                        val distinctSourceColumns: Seq[String] = sourceColumns.distinct
                        withClue(s"Column order for ${source}: ") {
                            consolidatedValueColumns.filter(distinctSourceColumns.toSet) shouldBe
                                distinctSourceColumns
                        }
                    })
                result.schema.fields.map(field => field.name -> field.dataType).toMap shouldBe (
                    measurements.map(_.outputColumn -> DoubleType).toMap ++ Map(
                        "device_name" -> StringType,
                        "timestamp"   -> TimestampType,
                        "complete"    -> BooleanType
                    )
                )

                val rowsBySource: Map[String, Row] = result
                    .collect()
                    .map(row => row.getAs[String]("device_name") -> row)
                    .toMap

                rowsBySource.keySet shouldBe measurements.map(_.source).toSet
                rowsBySource.values.foreach({ row =>
                    row.getAs[Timestamp]("timestamp") shouldBe new Timestamp(timestamp)
                    row.getAs[Boolean]("complete") shouldBe true
                })
                measurements.foreach({ measurement =>
                    withClue(s"${measurement.source}.${measurement.outputColumn}: ") {
                        rowsBySource(measurement.source)
                            .getAs[Double](measurement.outputColumn) shouldBe fixtureValue(measurement).toDouble
                    }
                })
            } finally {
                deleteRecursively(tempDir)
            }
        }
    })

    test("getData should support mixed boolean and numeric measurement types") {
        val tempDir: Path = Files.createTempDirectory("procem-transformer-mixed-types-test-")
        try {
            val inputDir: Path     = Files.createDirectories(tempDir.resolve("input"))
            val metadataPath: Path = tempDir.resolve("metadata.csv")

            writeFile(
                metadataPath,
                "rtl_id;serial_number;laatuvahti_name;datatype;name;path;unit;iot_ticket;active\n" +
                    "1;sn1;Alarm;bool;meter_devA;/;;;x\n" +
                    "2;sn1;Power;double;meter_devA;/;W;;x\n"
            )

            writeFile(
                inputDir.resolve("2026-03-01_part_001.csv"),
                "1\ttrue\t1716200000000\n" +
                    "2\t123.45\t1716200000000\n"
            )

            val transformer = new PowerQualityTransformer(
                spark,
                ProcemInfo(
                    inputPathBase = inputDir.toString,
                    metadataPath = metadataPath.toString,
                    consideredIds = None,
                    schemaInfo = SchemaInfo("main", "procem")
                )
            )

            val resultDF = transformer.getData("2026-03-01")
            resultDF.count() shouldBe 1L

            val row: Row = resultDF.collect().head
            row.getAs[String]("device_name") shouldBe "devA"
            row.getAs[Boolean]("alarm") shouldBe true
            row.getAs[Double]("powerw") shouldBe 123.45
            row.getAs[Boolean]("complete") shouldBe true
        } finally {
            deleteRecursively(tempDir)
        }
    }

    test("getSources should return the single consolidated ProCem table") {
        val tempDir: Path = Files.createTempDirectory("procem-transformer-test-")
        try {
            val inputDir: Path     = Files.createDirectories(tempDir.resolve("input"))
            val metadataPath: Path = tempDir.resolve("metadata.csv")

            writeFile(
                metadataPath,
                "rtl_id;serial_number;laatuvahti_name;datatype;name;path;unit;iot_ticket;active\n" +
                    "1;sn1;Voltage;float;meter_devA;/;V;;x\n" +
                    "2;sn1;Current;int;meter_devA;/;A;;x\n" +
                    "3;sn2;Power;double;meter_devB;/;W;;x\n" +
                    "4;sn3;Ignored;double;meter_devC;/;W;;\n"
            )

            writeFile(
                inputDir.resolve("2026-05-20_part_001.csv"),
                "1\t230.5\t1716200000000\n" +
                    "2\t5\t1716200000000\n" +
                    "3\t100.1\t1716200000000\n"
            )

            val transformer = new PowerQualityTransformer(
                spark,
                ProcemInfo(
                    inputPathBase = inputDir.toString,
                    metadataPath = metadataPath.toString,
                    consideredIds = None,
                    schemaInfo = SchemaInfo("main", "procem")
                )
            )

            transformer.getSources("2026-05-20") shouldBe Seq("power_quality_measurements_procem")
        } finally {
            deleteRecursively(tempDir)
        }
    }

    test("getTableInfo should preserve metadata column order in the consolidated table") {
        val tempDir: Path = Files.createTempDirectory("procem-transformer-filter-test-")
        try {
            val inputDir: Path     = Files.createDirectories(tempDir.resolve("input"))
            val metadataPath: Path = tempDir.resolve("metadata.csv")

            writeFile(
                metadataPath,
                "rtl_id;serial_number;laatuvahti_name;datatype;name;path;unit;iot_ticket;active;description\n" +
                    "20;sn1;Voltage;float;meter_devA;/;V;;x;Phase voltage\n" +
                    "10;sn1;Current;int;meter_devA;/;A;;x;Phase current\n" +
                    "30;sn2;Power;double;meter_devB;/;W;;x;Active power\n" +
                    "40;sn2;Voltage;float;meter_devB;/;V;;x;Phase voltage \n"
            )

            writeFile(
                inputDir.resolve("2026-05-20_part_001.csv"),
                "20\t230.5\t1716200000000\n" +
                    "10\t5\t1716200000000\n" +
                    "30\t100.1\t1716200000000\n"
            )

            val transformer = new PowerQualityTransformer(
                spark,
                ProcemInfo(
                    inputPathBase = inputDir.toString,
                    metadataPath = metadataPath.toString,
                    consideredIds = None,
                    schemaInfo = SchemaInfo("main", "procem")
                )
            )

            val tableInfo = transformer.getTableInfo("devA")

            tableInfo.table shouldBe "power_quality_measurements_procem"
            tableInfo.identifierColumns shouldBe Seq("device_name", "timestamp")
            tableInfo.completeColumn shouldBe Some("complete")
            tableInfo.filterByMainIdentifier shouldBe false
            tableInfo.valueColumns shouldBe Some(Seq("powerw", "voltagev", "currenta"))
            tableInfo.columnComments("voltagev") shouldBe "Unit: V, Description: Phase voltage"
            tableInfo.columnComments("powerw") shouldBe "Unit: W, Description: Active power"
        } finally {
            deleteRecursively(tempDir)
        }
    }

    private def writeFile(path: Path, content: String): Unit = {
        Files.writeString(path, content, StandardCharsets.UTF_8)
    }

    private def readFixtureMeasurements(metadataPath: Path): Seq[ProcemFixtureMeasurement] = {
        Files
            .readAllLines(metadataPath, StandardCharsets.UTF_8)
            .toArray(new Array[String](0))
            .toSeq
            .drop(1)
            .map(_.split(";", -1))
            .filter(fields => fields(8) == "x")
            .map({ fields =>
                val sourceParts: Array[String] = fields(4).split("_", -1)
                withClue(s"Invalid source name in ${metadataPath}: ${fields(4)}: ") {
                    sourceParts.length should be >= 2
                }

                val unitSuffix: String = fields(6) match {
                    case "" | "NaN" | "%" | "Hz" => ""
                    case unit                       => unit
                }

                ProcemFixtureMeasurement(
                    id = fields(0).toLong,
                    source = sourceParts(1),
                    outputColumn = s"${fields(2)}${unitSuffix}".toLowerCase(Locale.ROOT),
                    dataType = fields(3).toLowerCase(Locale.ROOT)
                )
            })
    }

    private def fixtureValue(measurement: ProcemFixtureMeasurement): String = {
        s"${measurement.id}.25"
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
