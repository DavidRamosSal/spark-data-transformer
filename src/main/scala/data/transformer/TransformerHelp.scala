package data.transformer

import data.info.ArgumentInfo
import org.apache.spark.sql.SparkSession

trait TransformerHelp[T <: Transformer] {
    def requiresDate: Boolean = false

    def printTransformerHelp(): Unit

    def apply(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        outputPath: String
    ): T
}
