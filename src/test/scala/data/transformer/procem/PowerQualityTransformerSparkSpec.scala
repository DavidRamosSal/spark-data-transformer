package data.transformer.procem

import data.info.SchemaInfo
import data.info.procem.ProcemInfo
import data.testsupport.SparkLocalSession
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.IteratorHasAsScala

class PowerQualityTransformerSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {

    test("getSources should parse source names from metadata transformation") {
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

            transformer.getSources("2026-05-20") should contain theSameElementsAs Seq("devA", "devB")
        } finally {
            deleteRecursively(tempDir)
        }
    }

    test("getTableInfo should derive value columns from transformed metadata") {
        val tempDir: Path = Files.createTempDirectory("procem-transformer-filter-test-")
        try {
            val inputDir: Path     = Files.createDirectories(tempDir.resolve("input"))
            val metadataPath: Path = tempDir.resolve("metadata.csv")

            writeFile(
                metadataPath,
                "rtl_id;serial_number;laatuvahti_name;datatype;name;path;unit;iot_ticket;active\n" +
                    "1;sn1;Voltage;float;meter_devA;/;V;;x\n" +
                    "2;sn1;Current;int;meter_devA;/;A;;x\n" +
                    "3;sn2;Power;double;meter_devB;/;W;;x\n"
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

            val tableInfo = transformer.getTableInfo("devA")

            tableInfo.table shouldBe "devA"
            tableInfo.identifierColumns shouldBe Seq("device_name", "timestamp")
            tableInfo.completeColumn shouldBe Some("complete")
            tableInfo.valueColumns.getOrElse(Seq.empty) should contain theSameElementsAs Seq("voltagev", "currenta")
        } finally {
            deleteRecursively(tempDir)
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
