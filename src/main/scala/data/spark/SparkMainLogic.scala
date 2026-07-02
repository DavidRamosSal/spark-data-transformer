package data.spark

import data.info.{ArgumentInfo, Constants, UnityCatalogInfo}
import data.transformer.{Transformer, TransformerFactory}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel

object SparkMainLogic {
    val logPrefix: String = Constants.logPrefix

    @SuppressWarnings(Array("BooleanParameter"))
    def main(
        spark: SparkSession,
        argumentInfo: ArgumentInfo,
        unityCatalogInfo: UnityCatalogInfo,
        verbose: Boolean
    ): Boolean = {
        val transformer: Transformer = TransformerFactory.getTransformer(
            spark,
            argumentInfo,
            unityCatalogInfo.catalog
        )
        val dateString: String = argumentInfo.dateString.getOrElse("")

        val sources: Seq[String] =
            transformer.getSources(dateString)
        if (verbose) {
            println(s"${logPrefix}Found ${sources.length} sources.")
        }

        val dataDF: DataFrame = transformer
            .getData(dateString)
            .persist(StorageLevel.MEMORY_AND_DISK)
        if (verbose) {
            println(
                s"${logPrefix}Input data has ${dataDF.count()} rows."
            )
        }

        // Store data for each source
        var storeSuccess: Boolean = true
        println(
            s"${logPrefix}Storing data in ${sources.length} table(s)"
        )

        if (
            SparkWriteUtils.createSchemaIfNotExists(
                spark,
                unityCatalogInfo,
                transformer.getSchemaInfo()
            )
        ) {
            if (verbose) {
                println(
                    s"${logPrefix}Schema ${transformer.getSchemaInfo().getFullName()} is ready."
                )
            }
        } else {
            println(
                s"${logPrefix}Failed to create or access schema ${transformer.getSchemaInfo().getFullName()}."
            )
            storeSuccess = false
        }

        sources
            .foreach(sourceName => {
                if (storeSuccess) {
                    println(logPrefix)
                    val success: Boolean = SparkWriteUtils.storeData(
                        unityCatalogInfo,
                        dataDF,
                        transformer
                            .getTableInfo(sourceName)
                            .copy(tableDescriptionPath = argumentInfo.tableDescriptionPath),
                        verbose
                    )
                    if (success) {
                        println(
                            s"${logPrefix}Data from source ${sourceName} stored successfully."
                        )
                    } else {
                        println(
                            s"${logPrefix}Failed to store data from source ${sourceName}."
                        )
                        storeSuccess = false
                    }
                }
            })

        dataDF.unpersist()
        storeSuccess
    }
}
