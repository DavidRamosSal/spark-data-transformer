package data.spark

import data.info.{ArgumentInfo, Constants, UnityCatalogInfo}
import data.transformer.{Transformer, TransformerFactory}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel


object SparkMainLogic {
    val logPrefix: String = Constants.logPrefix

    def main(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        unityCatalogInfo: UnityCatalogInfo,
        verbose: Boolean,
    ): Unit = {
        val transformer: Transformer = TransformerFactory.getTransformer(spark, argumentInfo, unityCatalogInfo.catalog)

        val sources: Seq[String] = transformer.getSources()
        if (verbose) {
            println(s"${logPrefix}Found ${sources.length} sources.")
        }

        val dataDF: DataFrame = transformer.getData(argumentInfo.dateString)
            .persist(StorageLevel.MEMORY_AND_DISK)
        if (verbose) {
            println(s"${logPrefix}Data for date ${argumentInfo.dateString} has ${dataDF.count()} rows.")
        }


        // Store data for each source
        println(s"${logPrefix}Storing data from ${sources.length} sources for date ${argumentInfo.dateString}")
        SparkWriteUtils.createSchemaIfNotExists(spark, unityCatalogInfo, transformer.getSchemaInfo())
        sources
            .foreach(
                sourceName =>
                    SparkWriteUtils.storeData(
                        spark,
                        unityCatalogInfo,
                        dataDF,
                        transformer.getTableInfo(sourceName),
                        verbose
                    )
            )

        dataDF.unpersist()
    }
}
