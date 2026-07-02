package data.spark

import org.apache.spark.SparkException
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{aggregate, array, col, explode, lit, size, struct, when}
import scala.util.control.NonFatal

import data.info.{Constants, SchemaInfo, TableInfo, UnityCatalogInfo}
import data.http.HttpUtils

object SparkWriteUtils {
    val logPrefix: String = Constants.logPrefix

    val origAlias: String       = "orig"
    val newAlias: String        = "new"
    val updateTableName: String = "updated_data"

    private[spark] def readTableDescription(spark: SparkSession, descriptionPath: String): String = {
        spark.read
            .option("wholetext", true)
            .text(descriptionPath)
            .first()
            .getString(0)
            .trim
    }

    def createSchemaIfNotExists(
        spark: SparkSession,
        unityInfo: UnityCatalogInfo,
        schema: SchemaInfo
    ): Boolean = {
        // Creates the schema in Unity Catalog via REST if it does not already exist.
        try {
            if (!spark.catalog.databaseExists(schema.schema)) {
                println(
                    s"${logPrefix}Creating schema ${schema.getFullName()} in Unity Catalog"
                )
                if (HttpUtils.createSchema(unityInfo, schema)) {
                    println(
                        s"${logPrefix}Schema ${schema.getFullName()} created successfully."
                    )
                    true
                } else {
                    println(
                        s"${logPrefix}Failed to create schema ${schema.getFullName()}."
                    )
                    false
                }
            } else {
                true
            }
        } catch {
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while creating schema ${schema.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }

    def createTableIfNotExists(
        unityInfo: UnityCatalogInfo,
        table: TableInfo,
        exampleDF: DataFrame
    ): Boolean = {
        // Creates the table in Unity Catalog based on the columns in the input data frame if it does not already exist.
        try {
            val spark: SparkSession = exampleDF.sparkSession

            if (!spark.catalog.tableExists(table.getFullName())) {
                createSchemaIfNotExists(spark, unityInfo, table.getSchemaInfo())
                val tableForCreation: TableInfo = table.tableDescriptionPath match {
                    case Some(descriptionPath: String) =>
                        table.copy(
                            comment = Some(readTableDescription(spark, descriptionPath))
                        )
                    case None => table
                }
                println(
                    s"${logPrefix}Creating table ${table.getFullName()} in Unity Catalog"
                )
                if (HttpUtils.createTable(unityInfo, tableForCreation, exampleDF)) {
                    println(
                        s"${logPrefix}Table ${table.getFullName()} created successfully."
                    )
                    true
                } else {
                    println(
                        s"${logPrefix}Failed to create table ${table.getFullName()}."
                    )
                    false
                }
            } else {
                println(
                    s"${logPrefix}Table ${table.getFullName()} already exists."
                )
                true
            }
        } catch {
            case error: SparkException =>
                if (error.getMessage().contains("DELTA_PATH_DOES_NOT_EXIST")) {
                    println(
                        s"${logPrefix}Table ${table.getFullName()} likely exists in Unity Catalog but storage location does not exist yet. Assuming new data can be written to the table."
                    )
                    true
                } else {
                    println(
                        s"${logPrefix}SparkException while creating table ${table.getFullName()}: ${error.getMessage}"
                    )
                    throw error
                }
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while creating table ${table.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }

    def isTableEmpty(
        spark: SparkSession,
        table: TableInfo
    ): Boolean = {
        // Checks if the table is empty by querying for a single record.
        try {
            spark.read
                .table(table.getFullName())
                .head(1)
                .headOption
                .isEmpty
        } catch {
            case error: SparkException =>
                if (error.getMessage().contains("DELTA_TABLE_NOT_FOUND")) {
                    println(
                        s"${logPrefix}Table ${table.getFullName()} likely exists in Unity Catalog but storage location does not exist yet. Assuming new data can be written to the table."
                    )
                    true
                } else {
                    println(
                        s"${logPrefix}SparkException while checking if table ${table.getFullName()} is empty: ${error.getMessage}"
                    )
                    throw error
                }
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while checking if table ${table.getFullName()} is empty: ${error.getMessage}"
                )
                throw error
        }
    }

    @SuppressWarnings(Array("BooleanParameter"))
    def addNewData(
        dataDF: DataFrame,
        table: TableInfo,
        verbose: Boolean
    ): Boolean = {
        // Writes new data to a new/empty table.
        try {
            dataDF
                .writeTo(table.getFullName())
                .append()

            if (verbose) {
                println(
                    s"${logPrefix}${dataDF.count()} rows added to table ${table.getFullName()} successfully."
                )
            }
            true
        } catch {
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while writing new data to table ${table.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }

    @SuppressWarnings(Array("BooleanParameter"))
    def updateExistingData(
        existingDataDF: DataFrame,
        newDataDF: DataFrame,
        table: TableInfo,
        verbose: Boolean
    ): Boolean = {
        // Updates existing data in table. Assumes that the table exists and table.completeColumn is non-empty.
        try {
            val spark: SparkSession = existingDataDF.sparkSession
            import spark.implicits.newStringEncoder

            val completeColumnName: String     = table.completeColumn.getOrElse("")
            val identifierColumns: Seq[String] = table.identifierColumns

            val existingDataCheck: Column = table.identifierColumns
                .foldLeft(lit(true): Column)({ case (acc, colName) =>
                    acc && (
                        (col(s"${origAlias}.${colName}") === col(
                            s"${newAlias}.${colName}"
                        )) ||
                            (col(s"${origAlias}.${colName}").isNull && col(
                                s"${newAlias}.${colName}"
                            ).isNull)
                    )
                })
            // check for any new non-null values in the new data
            val updateCheck: Column = newDataDF.columns
                .filter(name =>
                    name != completeColumnName && !identifierColumns.contains(
                        name
                    )
                )
                .foldLeft(lit(false): Column)({ case (acc, name) =>
                    acc || (col(s"${newAlias}.${name}").isNotNull && col(
                        s"${origAlias}.${name}"
                    ).isNull)
                })

            // combine columns from old and new data
            val combineColumns: Array[Column] = existingDataDF.columns
                .filter(name =>
                    name != completeColumnName && !identifierColumns.contains(
                        name
                    )
                )
                .map(name =>
                    when(
                        col(s"${origAlias}.${name}").isNotNull,
                        col(s"${origAlias}.${name}")
                    )
                        .otherwise(col(s"${newAlias}.${name}"))
                        .alias(name)
                )

            // helper to determine the number of non-null identifier columns
            val numIdentifierColumns: Column = identifierColumns
                .map(colName => col(colName).isNotNull)
                .zipWithIndex
                .foldLeft(lit(0): Column)({ case (acc, (condition, index)) =>
                    acc + when(condition, 1).otherwise(0)
                })

            // example data to determine the expected columns for completeColumn calculation
            val exampleDataColumns: Seq[Seq[String]] =
                identifierColumns.zipWithIndex
                    // create conditions for relevant combinations of non-null identifier columns
                    .map({ case (colName, index) =>
                        identifierColumns.zipWithIndex
                            .foldLeft(lit(true): Column)({ case (acc, (innerColName, innerIndex)) =>
                                acc && (
                                    if (innerIndex <= index) {
                                        col(innerColName).isNotNull
                                    } else {
                                        col(innerColName).isNull
                                    }
                                )
                            })
                    })
                    // map the conditions to sequences of non-null column names
                    .map(condition => {
                        val exampleData: DataFrame = existingDataDF
                            .union(newDataDF)
                            .filter(col(completeColumnName) && condition)
                            .limit(1)
                        exampleData
                            .select(
                                array(
                                    exampleData.columns
                                        .filter(name =>
                                            name != completeColumnName && !identifierColumns
                                                .contains(name)
                                        )
                                        .map(name =>
                                            struct(
                                                lit(name).alias("name"),
                                                col(name).isNotNull.alias(
                                                    "is_not_null"
                                                )
                                            )
                                        )
                                        .toIndexedSeq: _*
                                ).alias("columns")
                            )
                            .withColumn("column", explode(col("columns")))
                            .filter(col("column.is_not_null"))
                            .select("column.name")
                            .as[String]
                            .collect()
                            .toSeq
                    })

            val nonCompleteExistingData: DataFrame = existingDataDF
                .filter(!col(completeColumnName))
                .alias(origAlias)

            val rowsToUpdate: DataFrame = newDataDF
                .alias(newAlias)
                .join(nonCompleteExistingData, existingDataCheck, "inner")
                .filter(updateCheck)
                .select(
                    (
                        identifierColumns.map(name => col(s"${newAlias}.${name}").alias(name)) ++
                            combineColumns
                    ): _*
                )
                .withColumn(
                    "example_columns",
                    explode(
                        array(
                            exampleDataColumns.zipWithIndex
                                .map({ case (columns, index) =>
                                    struct(
                                        lit(index + 1).alias(
                                            "identifier_count"
                                        ),
                                        array(columns.map(lit): _*)
                                            .alias("columns")
                                    )
                                }): _*
                        )
                    )
                )
                .filter(
                    numIdentifierColumns === col(
                        "example_columns.identifier_count"
                    )
                )
                .withColumn(
                    completeColumnName,
                    when(
                        size(col("example_columns.columns")) === 0,
                        lit(true)
                    ).otherwise(
                        aggregate(
                            col("example_columns.columns"),
                            lit(true),
                            (acc, currentColumn) => acc && currentColumn.isNotNull
                        )
                    )
                )
                .drop("example_columns")

            if (rowsToUpdate.isEmpty) {
                true
            } else {
                if (verbose) {
                    println(
                        s"${logPrefix}${rowsToUpdate.count()} rows will be updated in table ${table.getFullName()} with new information"
                    )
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
        } catch {
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while updating existing data in table ${table.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }

    @SuppressWarnings(Array("BooleanParameter"))
    def updateData(
        dataDF: DataFrame,
        table: TableInfo,
        verbose: Boolean
    ): Boolean = {
        // Updates existing data in table. Assumes that the table exists. Any existing data will not be overwritten.

        try {
            val spark: SparkSession = dataDF.sparkSession

            val existingData: DataFrame = spark.read
                .table(table.getFullName())
                .alias(origAlias)

            val existingDataCheck: Column = table.identifierColumns
                .foldLeft(lit(true): Column)({ case (acc, colName) =>
                    acc && (
                        (col(s"${origAlias}.${colName}") === col(
                            s"${newAlias}.${colName}"
                        )) ||
                            (col(s"${origAlias}.${colName}").isNull && col(
                                s"${newAlias}.${colName}"
                            ).isNull)
                    )
                })

            val rowsToInsert = dataDF
                .alias(newAlias)
                .join(
                    existingData.alias(origAlias),
                    existingDataCheck,
                    "left_anti"
                )

            val hasRowsToInsert: Boolean = !rowsToInsert.isEmpty

            if (verbose) {
                val rowsToInsertCount: Long =
                    if (hasRowsToInsert) rowsToInsert.count() else 0L
                println(
                    s"${logPrefix}${rowsToInsertCount} rows will be appended to table ${table.getFullName()}"
                )
            }

            if (hasRowsToInsert) {
                rowsToInsert
                    .writeTo(table.getFullName())
                    .append()
            }

            if (table.completeColumn.nonEmpty) {
                if (
                    updateExistingData(
                        existingData,
                        dataDF,
                        table,
                        verbose
                    )
                ) {
                    if (verbose) {
                        println(
                            s"${logPrefix}Data updated in table ${table.getFullName()} successfully."
                        )
                    }
                    true
                } else {
                    println(
                        s"${logPrefix}Failed to update data in table ${table.getFullName()}."
                    )
                    false
                }
            } else {
                if (verbose) {
                    println(
                        s"${logPrefix}Table ${table.getFullName()} does not have a complete column defined. Skipping update of existing data."
                    )
                }
                true
            }
        } catch {
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while updating data in table ${table.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }

    def printRowCount(spark: SparkSession, table: TableInfo): Unit = {
        try {
            val rowCount: Long = spark.read
                .table(table.getFullName())
                .count()
            println(
                s"${logPrefix}Table ${table.getFullName()} currently has ${rowCount} rows."
            )
        } catch {
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while counting rows in table ${table.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }

    @SuppressWarnings(Array("BooleanParameter"))
    def storeData(
        unityInfo: UnityCatalogInfo,
        dataDF: DataFrame,
        table: TableInfo,
        verbose: Boolean
    ): Boolean = {
        try {
            val spark: SparkSession = dataDF.sparkSession

            val tableDataFullColumnsDF: DataFrame =
                if (table.filterByMainIdentifier) {
                    val mainIdentifierColumn: String =
                        table.identifierColumns.headOption.getOrElse {
                            throw new RuntimeException(
                                s"Table ${table.getFullName()} does not have any identifier columns defined."
                            )
                        }
                    dataDF.filter(col(mainIdentifierColumn) === table.table)
                } else {
                    dataDF
                }

            if (tableDataFullColumnsDF.isEmpty) {
                println(
                    s"${logPrefix}No data to write to table ${table.getFullName()}"
                )
                return true
            }

            val missingIdentifierColumns: Seq[String] = table.identifierColumns.filterNot(
                dataDF.columns.contains
            )
            if (missingIdentifierColumns.nonEmpty) {
                throw new RuntimeException(
                    s"Data for table ${table.getFullName()} is missing identifier columns: ${missingIdentifierColumns.mkString(", ")}"
                )
            }

            val tableDataDF: DataFrame = table.valueColumns match {
                case Some(valueColumns: Seq[String]) =>
                    val missingColumns: Seq[String] = valueColumns.filterNot(
                        dataDF.columns.contains
                    )
                    if (missingColumns.nonEmpty) {
                        throw new RuntimeException(
                            s"Data for table ${table.getFullName()} is missing expected value columns: ${missingColumns.mkString(", ")}"
                        )
                    }

                    val completeColumns: Seq[String] = table.completeColumn match {
                        case Some(completeColumnName: String) =>
                            if (!dataDF.columns.contains(completeColumnName)) {
                                throw new RuntimeException(
                                    s"Data for table ${table.getFullName()} is missing complete column: ${completeColumnName}"
                                )
                            }
                            Seq(completeColumnName)
                        case None => Seq.empty
                    }

                    tableDataFullColumnsDF.select(
                        (table.identifierColumns ++ valueColumns ++ completeColumns).map(name => col(name)): _*
                    )
                // if valueColumns is not defined, use all columns from dataDF
                case None => tableDataFullColumnsDF
            }

            val tableCheck: Boolean = createTableIfNotExists(
                unityInfo,
                table,
                tableDataDF.limit(1)
            )
            if (!tableCheck) {
                println(
                    s"${logPrefix}Failed to create or access table ${table.getFullName()}."
                )
                false
            } else if (isTableEmpty(spark, table)) {
                if (addNewData(tableDataDF, table, verbose)) {
                    println(
                        s"${logPrefix}Data added to empty table ${table.getFullName()} successfully."
                    )
                    if (verbose) {
                        printRowCount(spark, table)
                    }
                    true
                } else {
                    println(
                        s"${logPrefix}Failed to add data to empty table ${table.getFullName()}."
                    )
                    false
                }
            } else {
                if (updateData(tableDataDF, table, verbose)) {
                    println(
                        s"${logPrefix}Data updated in existing table ${table.getFullName()} successfully."
                    )
                    if (verbose) {
                        printRowCount(spark, table)
                    }
                    true
                } else {
                    println(
                        s"${logPrefix}Failed to update data in existing table ${table.getFullName()}."
                    )
                    false
                }
            }
        } catch {
            case NonFatal(error) =>
                println(
                    s"${logPrefix}Error while writing data to table ${table.getFullName()}: ${error.getMessage}"
                )
                throw error
        }
    }
}
