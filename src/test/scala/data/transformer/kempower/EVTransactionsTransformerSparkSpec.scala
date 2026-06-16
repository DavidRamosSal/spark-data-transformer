package data.transformer.kempower

import data.info.SchemaInfo
import data.info.kempower.EVTransactionsInfo
import data.testsupport.SparkLocalSession
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{DoubleType, IntegerType, StringType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.IteratorHasAsScala

class EVTransactionsTransformerSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {

    test("getData should load the named CSV file with expected types and without index") {
        val tempDir: Path = Files.createTempDirectory("kempower-transformer-test-")
        try {
            val inputFileName: String = "ev_transactions.csv"
            val inputPath: Path       = tempDir.resolve(inputFileName)
            writeInputCsv(inputPath)

            val transformer = new EVTransactionsTransformer(
                spark,
                EVTransactionsInfo(
                    inputPathBase = tempDir.toString,
                    inputFileName = inputFileName,
                    schemaInfo = SchemaInfo("main", "kempower")
                )
            )

            val resultDF = transformer.getData("2026-05-20")

            resultDF.columns.toSeq shouldBe Seq(
                "transactionId",
                "country",
                "EVModel",
                "year",
                "month",
                "quarter",
                "soc",
                "tempC",
                "sampleTime10sIncrement",
                "weekday",
                "avgPowerW",
                "avgCurrentA",
                "avgVoltageV"
            )
            resultDF.schema("transactionId").dataType shouldBe StringType
            resultDF.schema("country").dataType shouldBe StringType
            resultDF.schema("EVModel").dataType shouldBe StringType
            resultDF.schema("year").dataType shouldBe IntegerType
            resultDF.schema("month").dataType shouldBe IntegerType
            resultDF.schema("quarter").dataType shouldBe IntegerType
            resultDF.schema("soc").dataType shouldBe DoubleType
            resultDF.schema("tempC").dataType shouldBe DoubleType
            resultDF.schema("sampleTime10sIncrement").dataType shouldBe IntegerType
            resultDF.schema("weekday").dataType shouldBe StringType
            resultDF.schema("avgPowerW").dataType shouldBe DoubleType
            resultDF.schema("avgCurrentA").dataType shouldBe DoubleType
            resultDF.schema("avgVoltageV").dataType shouldBe DoubleType

            resultDF.count() shouldBe 3L
            val transactionRows: Seq[Row] = resultDF
                .filter("transactionId = 'transaction-1'")
                .orderBy("sampleTime10sIncrement")
                .collect()
                .toSeq

            transactionRows.map(_.getAs[Int]("sampleTime10sIncrement")) shouldBe Seq(0, 1)
            transactionRows.map(_.getAs[Double]("avgPowerW")) shouldBe Seq(11000.0, 11200.0)
        } finally {
            deleteRecursively(tempDir)
        }
    }

    test("getSources should return only the EV transactions table") {
        val tempDir: Path = Files.createTempDirectory("kempower-transformer-sources-test-")
        try {
            val transformer = new EVTransactionsTransformer(
                spark,
                EVTransactionsInfo(
                    inputPathBase = tempDir.toString,
                    inputFileName = "ev_transactions.csv",
                    schemaInfo = SchemaInfo("main", "kempower")
                )
            )

            transformer.getSources("2026-05-20") shouldBe Seq("ev_transactions")
        } finally {
            deleteRecursively(tempDir)
        }
    }

    test("getTableInfo should configure the single Kempower table") {
        val tempDir: Path = Files.createTempDirectory("kempower-transformer-table-info-test-")
        try {
            val transformer = new EVTransactionsTransformer(
                spark,
                EVTransactionsInfo(
                    inputPathBase = tempDir.toString,
                    inputFileName = "ev_transactions.csv",
                    schemaInfo = SchemaInfo("main", "kempower")
                )
            )

            val tableInfo = transformer.getTableInfo("ev_transactions")

            tableInfo.catalog shouldBe "main"
            tableInfo.schema shouldBe "kempower"
            tableInfo.table shouldBe "ev_transactions"
            tableInfo.identifierColumns shouldBe Seq(
                "transactionId",
                "sampleTime10sIncrement"
            )
            tableInfo.valueColumns.getOrElse(Seq.empty) shouldBe Seq(
                "country",
                "EVModel",
                "year",
                "month",
                "quarter",
                "soc",
                "tempC",
                "weekday",
                "avgPowerW",
                "avgCurrentA",
                "avgVoltageV"
            )
            tableInfo.valueColumns.getOrElse(Seq.empty) should not contain "index"
            tableInfo.completeColumn shouldBe None
            tableInfo.filterByMainIdentifier shouldBe false
        } finally {
            deleteRecursively(tempDir)
        }
    }

    private def writeInputCsv(path: Path): Unit = {
        val content: String =
            "index,transactionId,country,EVModel,year,month,quarter," +
                "soc,tempC,sampleTime10sIncrement,weekday,avgPowerW,avgCurrentA,avgVoltageV\n" +
                "0,transaction-1,FI,Model A,2026,1,1,25.5,-5.0,0,Monday,11000.0,16.0,687.5\n" +
                "1,transaction-1,FI,Model A,2026,1,1,26.0,-5.0,1,Monday,11200.0,16.2,691.4\n" +
                "2,transaction-2,SE,Model B,2026,4,2,75.0,8.5,0,Friday,22000.0,32.0,687.5\n"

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
