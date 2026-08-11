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
import scala.jdk.CollectionConverters.IteratorHasAsScala

class ElectricityPriceTransformerSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {

    private val metadataPath: Path =
        Path.of("src/main/scala/data/transformer/procem/NordPool_IDs.csv")

    test("getData should preserve the Nord Pool price output contract") {
        val tempDir: Path = Files.createTempDirectory("procem-electricity-price-test-")
        try {
            val inputDir: Path  = Files.createDirectories(tempDir.resolve("input"))
            val timestamp: Long = 1716200000000L
            Files.writeString(
                inputDir.resolve("2026-05-20_part_001.csv"),
                s"26001\t42.75\t${timestamp}\n",
                StandardCharsets.UTF_8
            )

            val transformer = new ElectricityPriceTransformer(
                spark,
                ProcemInfo(
                    inputPathBase = inputDir.toString,
                    metadataPath = metadataPath.toString,
                    consideredIds = None,
                    schemaInfo = SchemaInfo("main", "bronze")
                )
            )

            val result = transformer.getData("2026-05-20")

            result.columns.toSeq shouldBe Seq("device_name", "timestamp", "price_FI", "complete")
            result.schema.fields.map(field => field.name -> field.dataType).toMap shouldBe Map(
                "device_name" -> StringType,
                "timestamp"   -> TimestampType,
                "price_FI"    -> DoubleType,
                "complete"    -> BooleanType
            )

            val row: Row = result.collect().head
            row.getAs[String]("device_name") shouldBe "ElectricityPrice"
            row.getAs[Timestamp]("timestamp") shouldBe new Timestamp(timestamp)
            row.getAs[Double]("price_FI") shouldBe 42.75
            row.getAs[Boolean]("complete") shouldBe true
        } finally {
            deleteRecursively(tempDir)
        }
    }

    test("getSources and getTableInfo should configure one consolidated price table") {
        val transformer = new ElectricityPriceTransformer(
            spark,
            ProcemInfo(
                inputPathBase = "/unused",
                metadataPath = metadataPath.toString,
                consideredIds = None,
                schemaInfo = SchemaInfo("main", "bronze")
            )
        )

        transformer.getSources("2026-05-20") shouldBe Seq("electricity_prices_procem")

        val tableInfo = transformer.getTableInfo("ignored")
        tableInfo.getFullName() shouldBe "main.bronze.electricity_prices_procem"
        tableInfo.identifierColumns shouldBe Seq("device_name", "timestamp")
        tableInfo.valueColumns shouldBe Some(Seq("price_FI"))
        tableInfo.completeColumn shouldBe Some("complete")
        tableInfo.filterByMainIdentifier shouldBe false
        tableInfo.columnComments shouldBe Map(
            "price_FI" -> "Unit: EUR/MWh, Description: Electricity Spot Price for Finland"
        )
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
