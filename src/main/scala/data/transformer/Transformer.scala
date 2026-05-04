package data.transformer

import data.info.{SchemaInfo, TableInfo}
import org.apache.spark.sql.DataFrame


trait Transformer {
    def getData(dateString: String): DataFrame
    def getSources(dateString: String): Seq[String]
    def getSchemaInfo(): SchemaInfo
    def getTableInfo(sourceName: String): TableInfo
}
