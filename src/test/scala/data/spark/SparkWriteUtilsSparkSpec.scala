package data.spark

import data.testsupport.SparkLocalSession
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SparkWriteUtilsSparkSpec extends AnyFunSuite with Matchers with SparkLocalSession {
    test("readTableDescription should read a multiline description through Spark") {
        val tempDir: Path        = Files.createTempDirectory("table-description-test-")
        val descriptionPath: Path = tempDir.resolve("description.txt")

        try {
            Files.writeString(
                descriptionPath,
                "  First line\nSecond line  \n",
                StandardCharsets.UTF_8
            )

            SparkWriteUtils.readTableDescription(spark, descriptionPath.toString) shouldBe
                "First line\nSecond line"
        } finally {
            Files.deleteIfExists(descriptionPath)
            Files.deleteIfExists(tempDir)
        }
    }
}
