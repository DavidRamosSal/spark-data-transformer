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
        val transformer: Option[Transformer] = argumentInfo.dataType match {
            case Constants.procemPowerQualityType =>
                Some(
                    ProcemPowerQualityTransformer(
                        spark,
                        argumentInfo,
                        catalogName
                    )
                )
            case Constants.sechaPowerQualityType =>
                Some(
                    SechaPowerQualityTransformer(
                        spark,
                        argumentInfo,
                        catalogName
                    )
                )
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
