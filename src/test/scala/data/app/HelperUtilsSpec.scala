package data.app

import data.info.ArgumentInfo
import data.info.EnvironmentInfo
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class HelperUtilsSpec extends AnyFunSuite with Matchers with BeforeAndAfterEach {
    private final class ExitCalledException(val code: Int)
        extends RuntimeException

    private object ThrowingExitHandler extends HelperUtils.ExitHandler {
        override def exit(code: Int): Nothing = throw new ExitCalledException(code)
    }

    override protected def beforeEach(): Unit = {
        super.beforeEach()
        HelperUtils.exitHandler = ThrowingExitHandler
    }

    override protected def afterEach(): Unit = {
        try {
            HelperUtils.resetExitHandler()
        } finally {
            super.afterEach()
        }
    }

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

    test("getArgumentInfo should exit with code 0 for --help") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(Array("--help"))
        }

        thrown.code shouldBe 0
    }

    test("getArgumentInfo should exit with code 1 for invalid number of args") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(Array("secha-power-quality", "2026-05-20"))
        }

        thrown.code shouldBe 1
    }

    test("checkEnvironmentVariables should exit with code 1 when required env values are missing") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.checkEnvironmentVariables(
                EnvironmentInfo(
                    sparkHost = "",
                    sparkPort = 15002,
                    ucUrl = "http://localhost:8080",
                    ucToken = "",
                    ucTokenType = "Bearer",
                    ucCatalog = "",
                    fullRowCount = false
                )
            )
        }

        thrown.code shouldBe 1
    }
}
