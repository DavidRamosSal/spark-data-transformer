package data.transformer.procem

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class GeneralUtilsSpec extends AnyFunSuite with Matchers {
    test("stringToRangeSequence should parse comma-separated ids and id ranges") {
        val ranges: Seq[Range] = GeneralUtils.stringToRangeSequence("1, 5, 10-12, 42")

        ranges shouldBe Seq(
            Range.inclusive(1, 1),
            Range.inclusive(5, 5),
            Range.inclusive(10, 12),
            Range.inclusive(42, 42)
        )
    }

    test("stringToRangeSequence should parse ranges with spaces around dash") {
        val ranges: Seq[Range] = GeneralUtils.stringToRangeSequence("3 - 7, 11")

        ranges shouldBe Seq(
            Range.inclusive(3, 7),
            Range.inclusive(11, 11)
        )
    }

    test("stringToRangeSequence should throw NumberFormatException for invalid tokens") {
        assertThrows[NumberFormatException] {
            GeneralUtils.stringToRangeSequence("1,a,3-5")
        }
    }

    test("mergeMeasurementOrders should preserve every source-specific column order") {
        val measurementsInMetadataOrder: Seq[(String, String)] = Seq(
            "device_a" -> "voltage",
            "device_a" -> "current",
            "device_b" -> "power",
            "device_b" -> "voltage"
        )

        GeneralUtils.mergeMeasurementOrders(measurementsInMetadataOrder) shouldBe Seq(
            "power",
            "voltage",
            "current"
        )
    }

    test("mergeMeasurementOrders should reject conflicting source-specific column orders") {
        val conflictingMeasurements: Seq[(String, String)] = Seq(
            "device_a" -> "voltage",
            "device_a" -> "current",
            "device_b" -> "current",
            "device_b" -> "voltage"
        )

        assertThrows[IllegalArgumentException] {
            GeneralUtils.mergeMeasurementOrders(conflictingMeasurements)
        }
    }
}
