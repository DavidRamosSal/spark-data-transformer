package data.transformer.secha

import java.nio.charset.StandardCharsets
import scala.io.{BufferedSource, Source}

object ElectrixColumnMetadata {
    private val metadataResourceName: String = "Electrix_measurements_extended.csv"

    lazy val comments: Map[String, String] = {
        val inputStream = Option(
            getClass.getClassLoader.getResourceAsStream(metadataResourceName)
        ).getOrElse {
            throw new IllegalStateException(
                s"Missing bundled Electrix metadata resource ${metadataResourceName}"
            )
        }
        val source: BufferedSource = Source.fromInputStream(
            inputStream,
            StandardCharsets.UTF_8.name()
        )

        try {
            source
                .getLines()
                .drop(1)
                .filter(_.nonEmpty)
                .map(line => {
                    val fields: Array[String] = line.split(";", -1)
                    if (fields.length != 6) {
                        throw new IllegalArgumentException(
                            s"Invalid Electrix metadata row: ${line}"
                        )
                    }

                    val outputColumn: String = fields(0) match {
                        case "meter" => "device_id"
                        case "id"    => "event_id"
                        case name    => name
                    }
                    val unit: String        = fields(3)
                    val explanation: String = fields(5)

                    outputColumn -> s"Unit: ${unit}, Explanation: ${explanation}"
                })
                .toMap
        } finally {
            source.close()
        }
    }
}
