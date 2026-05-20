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
}
