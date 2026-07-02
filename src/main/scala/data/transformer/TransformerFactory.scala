package data.transformer

import data.app.HelperUtils
import data.info.{ArgumentInfo, Constants}
import org.apache.spark.sql.SparkSession

object TransformerFactory {
    val logPrefix: String = Constants.logPrefix

    private val transformerRegistry: Map[String, TransformerHelp[_ <: Transformer]] = Map(
        Constants.procemPowerQualityType     -> data.transformer.procem.PowerQualityTransformer,
        Constants.procemElectricityPriceType -> data.transformer.procem.ElectricityPriceTransformer,
        Constants.procemSolarInverterType    -> data.transformer.procem.SolarInverterTransformer,
        Constants.procemWeatherType          -> data.transformer.procem.WeatherTransformer,
        Constants.sechaPowerQualityType      -> data.transformer.secha.PowerQualityTransformer,
        Constants.kempowerEVTransactionsType -> data.transformer.kempower.EVTransactionsTransformer
    )

    def getTransformer(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        catalogName: String
    ): Transformer = {
        def printHelpAndExit(transformerObject: TransformerHelp[_ <: Transformer]): Unit = {
            HelperUtils.printHelp() // For the general help about the application
            transformerObject.printTransformerHelp()
            System.exit(0)
        }

        def possiblyPrintHelpAndExit(transformerObject: TransformerHelp[_ <: Transformer]): Unit = {
            if (argumentInfo.helpRequested) {
                printHelpAndExit(transformerObject)
            }
        }

        transformerRegistry
            .get(argumentInfo.dataType)
            .map({ entry =>
                possiblyPrintHelpAndExit(entry)
                if (entry.requiresDate && argumentInfo.dateString.isEmpty) {
                    println(
                        s"${logPrefix}Error: Data type ${argumentInfo.dataType} requires --date <YYYY-MM-DD>."
                    )
                    HelperUtils.printHelp()
                    entry.printTransformerHelp()
                    System.exit(1)
                }
                entry.apply(spark, argumentInfo, catalogName)
            })
            .getOrElse {
                println(s"${logPrefix}Error: Unknown data type: ${argumentInfo.dataType}")
                HelperUtils.printHelp()
                System.exit(1)
                throw new IllegalStateException("Unreachable after System.exit")
            }
    }
}
