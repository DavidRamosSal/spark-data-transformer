package data.app

import data.info.ArgumentInfo
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class HelperUtilsSpec extends AnyFunSuite with Matchers {
    test("getArgumentInfo should parse mandatory and optional args") {
        val args: Array[String] = Array(
            "secha-power-quality",
            "2026-05-20",
            "/tmp/input",
            "metadata/path.csv",
            "1,2,3"
        )

        val parsed: ArgumentInfo = HelperUtils.getArgumentInfo(args)

        parsed.dataType shouldBe "secha-power-quality"
        parsed.dateString shouldBe "2026-05-20"
        parsed.inputPathBase shouldBe "/tmp/input"
        parsed.otherArgs shouldBe Seq("metadata/path.csv", "1,2,3")
    }

    test("getArgumentInfo should keep optional args empty when only required args are provided") {
        val args: Array[String] = Array(
            "procem-weather",
            "2026-01-31",
            "/mnt/data"
        )

        val parsed: ArgumentInfo = HelperUtils.getArgumentInfo(args)

        parsed shouldBe ArgumentInfo(
            dataType = "procem-weather",
            dateString = "2026-01-31",
            inputPathBase = "/mnt/data",
            otherArgs = Seq.empty
        )
    }
}
