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
            "procem-power-quality",
            "/tmp/input",
            "--considered-ids",
            "1,2,3",
            "--date",
            "2026-05-20",
            "--metadata-path",
            "metadata/path.csv",
            "--table-description",
            "/tmp/table-description.txt"
        )

        val parsed: ArgumentInfo = HelperUtils.getArgumentInfo(args)

        parsed shouldBe ArgumentInfo(
            dataType = "procem-power-quality",
            dateString = Some("2026-05-20"),
            inputPathBase = "/tmp/input",
            tableDescriptionPath = Some("/tmp/table-description.txt"),
            metadataPath = Some("metadata/path.csv"),
            consideredIds = Some("1,2,3"),
            inputFileName = None,
            helpRequested = false
        )
    }

    test("getArgumentInfo should keep date and optional args empty when they are not provided") {
        val args: Array[String] = Array(
            "kempower-ev-transactions",
            "/mnt/data"
        )

        val parsed: ArgumentInfo = HelperUtils.getArgumentInfo(args)

        parsed shouldBe ArgumentInfo(
            dataType = "kempower-ev-transactions",
            dateString = None,
            inputPathBase = "/mnt/data",
            tableDescriptionPath = None,
            metadataPath = None,
            consideredIds = None,
            inputFileName = None,
            helpRequested = false
        )
    }

    test("getArgumentInfo should parse connector help as a flag") {
        val parsed: ArgumentInfo = HelperUtils.getArgumentInfo(
            Array("procem-weather", "/mnt/data", "--help")
        )

        parsed.helpRequested shouldBe true
    }

    test("getArgumentInfo should reject positional arguments after input path") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(
                Array("procem-weather", "/mnt/data", "metadata/path.csv")
            )
        }

        thrown.code shouldBe 1
    }

    test("getArgumentInfo should reject unknown options") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(
                Array("procem-weather", "/mnt/data", "--metadata", "metadata/path.csv")
            )
        }

        thrown.code shouldBe 1
    }

    test("getArgumentInfo should reject options without values") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(
                Array("procem-weather", "/mnt/data", "--metadata-path", "--date", "2026-05-20")
            )
        }

        thrown.code shouldBe 1
    }

    test("getArgumentInfo should reject duplicate options") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(
                Array(
                    "procem-weather",
                    "/mnt/data",
                    "--date",
                    "2026-05-20",
                    "--date",
                    "2026-05-21"
                )
            )
        }

        thrown.code shouldBe 1
    }

    test("getArgumentInfo should exit with code 0 for --help") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(Array("--help"))
        }

        thrown.code shouldBe 0
    }

    test("getArgumentInfo should exit with code 1 for invalid number of args") {
        val thrown: ExitCalledException = intercept[ExitCalledException] {
            HelperUtils.getArgumentInfo(Array("secha-power-quality"))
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
