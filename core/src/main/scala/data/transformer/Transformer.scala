package data.transformer

import data.info.{SchemaInfo, TableInfo}
import org.apache.spark.sql.DataFrame


trait Transformer {
    def getData(dateString: String): DataFrame
    def getSchemaInfo(): SchemaInfo
    def getSources(): Seq[String]
    def getTableInfo(sourceName: String): TableInfo
}
