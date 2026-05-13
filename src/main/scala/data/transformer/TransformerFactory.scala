package data.transformer

import data.app.HelperUtils
import data.info.{ArgumentInfo, Constants}
import data.transformer.procem.{PowerQualityTransformer => ProcemPowerQualityTransformer}
import data.transformer.secha.{PowerQualityTransformer => SechaPowerQualityTransformer}
import org.apache.spark.sql.SparkSession

object TransformerFactory {
    val logPrefix: String = Constants.logPrefix

    def getTransformer(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): Transformer = {
        def printHelpAndExit(transformerObject: TransformerHelp): Unit = {
            HelperUtils.printHelp() // For the general help about the application
            transformerObject.printTransformerHelp()
            System.exit(0)
        }

        def possiblyPrintHelpAndExit(transformerObject: TransformerHelp): Unit = {
            if (argumentInfo.otherArgs.length == 1 && argumentInfo.otherArgs.headOption.contains("--help")) {
                printHelpAndExit(transformerObject)
            }
        }

        val transformer: Option[Transformer] = argumentInfo.dataType match {
            case Constants.procemPowerQualityType => {
                possiblyPrintHelpAndExit(ProcemPowerQualityTransformer)
                Some(
                    ProcemPowerQualityTransformer(
                        spark,
                        argumentInfo,
                        catalogName
                    )
                )
            }
            case Constants.sechaPowerQualityType => {
                possiblyPrintHelpAndExit(SechaPowerQualityTransformer)
                Some(
                    SechaPowerQualityTransformer(
                        spark,
                        argumentInfo,
                        catalogName
                    )
                )
            }
            case _ => None
        }

        if (transformer.isEmpty) {
            println(
                s"${logPrefix}Error: Unknown data type: ${argumentInfo.dataType}"
            )
            HelperUtils.printHelp()
            System.exit(1)
        }

        transformer match {
            case Some(value) => value
            case None        => null
        }
    }
}
