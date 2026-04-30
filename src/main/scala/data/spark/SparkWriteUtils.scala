package data.spark

import org.apache.spark.SparkException
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{col, lit, udf, when}

import data.info.{Constants, SchemaInfo, TableInfo, UnityCatalogInfo}
import data.http.HttpUtils


object SparkWriteUtils {
    val logPrefix: String = Constants.logPrefix

    val origAlias: String = "orig"
    val newAlias: String = "new"
    val updateTableName: String = "updated_data"

    def createSchemaIfNotExists(
        spark: SparkSession,
        unityInfo: UnityCatalogInfo,
        schema: SchemaInfo
    ): Boolean = {
        // Creates the schema in Unity Catalog via REST if it does not already exist.
        try {
            if (!spark.catalog.databaseExists(schema.schema)) {
                println(s"${logPrefix}Creating schema ${schema.getFullName()} in Unity Catalog")
                if (HttpUtils.createSchema(unityInfo, schema)){
                    println(s"${logPrefix}Schema ${schema.getFullName()} created successfully.")
                    true
                }
                else {
                    println(s"${logPrefix}Failed to create schema ${schema.getFullName()}.")
                    false
                }
            }
            else {
                true
            }
        }
        catch {
            case error: Throwable =>
                println(s"${logPrefix}Error while creating schema ${schema.getFullName()}: ${error.getMessage}")
                throw error
        }
    }

    def createTableIfNotExists(
        spark: SparkSession,
        unityInfo: UnityCatalogInfo,
        table: TableInfo,
        exampleDF: DataFrame
    ): Boolean = {
        // Creates the table in Unity Catalog based on the columns in the input data frame if it does not already exist.
        try {
            if (!spark.catalog.tableExists(table.getFullName())) {
                createSchemaIfNotExists(spark, unityInfo, table.getSchemaInfo())
                println(s"${logPrefix}Creating table ${table.getFullName()} in Unity Catalog")
                if (HttpUtils.createTable(unityInfo, table, exampleDF)) {
                    println(s"${logPrefix}Table ${table.getFullName()} created successfully.")
                    true
                }
                else {
                    println(s"${logPrefix}Failed to create table ${table.getFullName()}.")
                    false
                }
            }
            else {
                println(s"${logPrefix}Table ${table.getFullName()} already exists.")
                true
            }
        }
        catch {
            case error: SparkException =>
                if (error.getMessage().contains("DELTA_PATH_DOES_NOT_EXIST")) {
                    println(s"${logPrefix}Table ${table.getFullName()} likely exists in Unity Catalog but storage location does not exist yet. Assuming new data can be written to the table.")
                    true
                }
                else {
                    println(s"${logPrefix}SparkException while creating table ${table.getFullName()}: ${error.getMessage}")
                    throw error
                }
            case error: Throwable =>
                println(s"${logPrefix}Error while creating table ${table.getFullName()}: ${error.getMessage}")
                throw error
        }
    }

    def isTableEmpty(
        spark: SparkSession,
        table: TableInfo
    ): Boolean = {
        // Checks if the table is empty by querying for a single record.
        try {
            spark
                .read
                .table(table.getFullName())
                .head(1)
                .headOption
                .isEmpty
        }
        catch {
            case error: SparkException =>
                if (error.getMessage().contains("DELTA_TABLE_NOT_FOUND")) {
                    println(s"${logPrefix}Table ${table.getFullName()} likely exists in Unity Catalog but storage location does not exist yet. Assuming new data can be written to the table.")
                    true
                }
                else {
                    println(s"${logPrefix}SparkException while checking if table ${table.getFullName()} is empty: ${error.getMessage}")
                    throw error
                }
            case error: Throwable =>
                println(s"${logPrefix}Error while checking if table ${table.getFullName()} is empty: ${error.getMessage}")
                throw error
        }
    }

    def addNewData(spark: SparkSession, dataDF: DataFrame, table: TableInfo, verbose: Boolean): Boolean = {
        // Writes new data to a new/empty table.
        try {
            dataDF
                .writeTo(table.getFullName())
                .append()

            if (verbose) {
                println(s"${logPrefix}${dataDF.count()} rows added to table ${table.getFullName()} successfully.")
            }
            true
        }
        catch {
            case error: Throwable =>
                println(s"${logPrefix}Error while writing new data to table ${table.getFullName()}: ${error.getMessage}")
                throw error
        }
    }

    def updateExistingData(
        spark: SparkSession,
        existingDataDF: DataFrame,
        newDataDF: DataFrame,
        table: TableInfo,
        verbose: Boolean
    ): Boolean = {
        // Updates existing data in table. Assumes that the table exists and table.completeColumn is non-empty.
        try {
            val completeColumnName: String = table.completeColumn.get
            val identifierColumns: Seq[String] = table.identifierColumns

            val existingDataCheck: Column = table.identifierColumns
                .map(colName => col(s"${origAlias}.${colName}") === col(s"${newAlias}.${colName}"))
                .reduce(_ && _)

            // check for any new non-null values in the new data
            val updateCheck: Column = newDataDF.columns
                .filter(name => name != completeColumnName && !identifierColumns.contains(name))
                .map(name => col(s"${newAlias}.${name}").isNotNull && col(s"${origAlias}.${name}").isNull)
                .reduce(_ || _)

            // combine columns from old and new data
            val combineColumns: Array[Column] = existingDataDF.columns
                .filter(name => name != completeColumnName && !identifierColumns.contains(name))
                .map(
                    name =>
                        when(col(s"${origAlias}.${name}").isNotNull, col(s"${origAlias}.${name}").as(name))
                            .otherwise(col(s"${newAlias}.${name}").as(name))
                )

            // helper to determine the significant identifier columns
            val identifierColumnConditions: Seq[Column] = identifierColumns
                .zipWithIndex
                .map({
                    case (colName, index) =>
                        table.identifierColumns
                            .zipWithIndex
                            .map({
                                case (innerColName, innerIndex) =>
                                    if (innerIndex <= index) {
                                        col(innerColName).isNotNull
                                    }
                                    else {
                                        col(innerColName).isNull
                                    }
                            })
                            .reduce(_ && _)
                })

            // helper to determine the number of non-null identifier columns
            val numIdentifierColumns: Column = table.identifierColumns
                .map(colName => col(colName).isNotNull)
                .zipWithIndex
                .map({
                    case (condition, index) =>
                        when(condition, index + 1).otherwise(0)
                })
                .reduce(_ + _)

            // example data to determine the expected columns for completeColumn calculation
            val exampleCompleteData: Seq[DataFrame] = identifierColumnConditions
                .map(
                    condition =>
                        existingDataDF
                            .union(newDataDF)
                            .filter(col(completeColumnName) && condition)
                            .limit(1)
                )

            // udf to calculate completeColumn
            val completeColumnCalculationUdf: UserDefinedFunction = udf(
                (identifierCount: Int) => identifierCount match {
                    case n: Int if n < 0 || n > table.identifierColumns.size => lit(false)
                    case _: Int => {
                        val exampleData: DataFrame = exampleCompleteData.apply(identifierCount)
                        exampleData.columns
                        .filter(
                            name =>
                                name != completeColumnName &&
                                !identifierColumns.contains(name) &&
                                exampleData.filter(col(name).isNull).isEmpty
                        )
                        .map(name => col(name).isNotNull)
                        .reduce(_ && _)
                    }
                }
            )

            val nonCompleteExistingData: DataFrame = existingDataDF
                .filter(!col(completeColumnName))
                .alias(origAlias)

            val rowsToUpdate: DataFrame = newDataDF
                .alias(newAlias)
                .join(nonCompleteExistingData, existingDataCheck, "inner")
                .filter(updateCheck)
                .select(
                    (
                        identifierColumns.map(name => col(s"${newAlias}.${name}")) ++
                        combineColumns ++
                        Seq(completeColumnCalculationUdf(numIdentifierColumns).as(completeColumnName))
                    ): _*
                )

            if (verbose) {
                println(s"${logPrefix}${rowsToUpdate.count()} rows will be updated in table ${table.getFullName()}) with new information")
            }

            rowsToUpdate.createOrReplaceTempView(updateTableName)
            val identifierColumnConditionsString: String = identifierColumns
                .map(name => s"target.${name} <=> source.${name}")
                .mkString(" AND ")
            spark.sql(s"""
                MERGE INTO ${table.getFullName()} AS target
                USING ${updateTableName} AS source
                ON ${identifierColumnConditionsString}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)

            true
        }

        catch {
            case error: Throwable =>
                println(s"${logPrefix}Error while updating existing data in table ${table.getFullName()}: ${error.getMessage}")
                throw error
        }
    }

    def updateData(spark: SparkSession, dataDF: DataFrame, table: TableInfo, verbose: Boolean): Boolean = {
        // Updates existing data in table. Assumes that the table exists. Any existing data will not be overwritten.
        val origAlias: String = "orig"
        val newAlias: String = "new"

        try {
            val existingData: DataFrame = spark
                .read
                .table(table.getFullName())
                .alias(origAlias)

            val existingDataCheck: Column = table.identifierColumns
                .map(colName => col(s"${origAlias}.${colName}") === col(s"${newAlias}.${colName}"))
                .reduce(_ && _)

            val rowsToInsert = dataDF
                .alias(newAlias)
                .join(
                    existingData.alias(origAlias),
                    existingDataCheck,
                    "left_anti"
                )

            if (verbose) {
                println(s"${logPrefix}${rowsToInsert.count()} rows will be appended to table ${table.getFullName()}")
            }

            rowsToInsert
                .writeTo(table.getFullName())
                .append()

            // if (table.completeColumn.nonEmpty) {
            //     if (updateExistingData(spark, existingData, dataDF, table, verbose)) {
            //         if (verbose) {
            //             println(s"${logPrefix}Data updated in table ${table.getFullName()} successfully.")
            //         }
            //         true
            //     }
            //     else {
            //         println(s"${logPrefix}Failed to update data in table ${table.getFullName()}.")
            //         false
            //     }
            // }
            // else {
            //     if (verbose) {
            //         println(s"${logPrefix}Table ${table.getFullName()} does not have a complete column defined. Skipping update of existing data.")
            //     }
            //     true
            // }
            true
        }
        catch {
            case error: Throwable =>
                println(s"${logPrefix}Error while updating data in table ${table.getFullName()}: ${error.getMessage}")
                throw error
        }
    }

    def printRowCount(spark: SparkSession, table: TableInfo): Unit = {
        try {
            val rowCount: Long = spark
                .read
                .table(table.getFullName())
                .count()
            println(s"${logPrefix}Table ${table.getFullName()} currently has ${rowCount} rows.")
        }
        catch {
            case error: Throwable =>
                println(s"${logPrefix}Error while counting rows in table ${table.getFullName()}: ${error.getMessage}")
                throw error
        }
    }

    def storeData(
        spark: SparkSession,
        unityInfo: UnityCatalogInfo,
        dataDF: DataFrame,
        table: TableInfo,
        verbose: Boolean
    ): Boolean = {
        try {
            val mainIdentifierColumn: String = table.identifierColumns.headOption.getOrElse {
                throw new RuntimeException(s"Table ${table.getFullName()} does not have any identifier columns defined.")
            }

            val tableDataDF: DataFrame = dataDF
                .filter(col(mainIdentifierColumn) === table.table)

            val tableCheck: Boolean = createTableIfNotExists(spark, unityInfo, table, tableDataDF.limit(1))
            if (!tableCheck) {
                println(s"${logPrefix}Failed to create or access table ${table.getFullName()}.")
                false
            }

            else if (isTableEmpty(spark, table)) {
                if (addNewData(spark, tableDataDF, table, verbose)) {
                    println(s"${logPrefix}Data added to empty table ${table.getFullName()} successfully.")
                    if (verbose) {
                        printRowCount(spark, table)
                    }
                    true
                }
                else {
                    println(s"${logPrefix}Failed to add data to empty table ${table.getFullName()}.")
                    false
                }
            }

            else {
                if (updateData(spark, tableDataDF, table, verbose)) {
                    println(s"${logPrefix}Data updated in existing table ${table.getFullName()} successfully.")
                    if (verbose) {
                        printRowCount(spark, table)
                    }
                    true
                }
                else {
                    println(s"${logPrefix}Failed to update data in existing table ${table.getFullName()}.")
                    false
                }
            }
        }
        catch {
            case error: Throwable =>
                println(s"${logPrefix}Error while writing data to table ${table.getFullName()}: ${error.getMessage}")
                throw error
        }
    }
}
