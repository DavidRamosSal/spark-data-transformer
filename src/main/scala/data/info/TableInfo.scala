package data.info
import data.info.SchemaInfo

final case class TableInfo(
    catalog: String,
    schema: String,
    table: String,
    comment: Option[String],
    identifierColumns: Seq[String],
    valueColumns: Option[Seq[String]],
    completeColumn: Option[String],
    filterByMainIdentifier: Boolean = true,
    tableDescriptionPath: Option[String] = None,
    columnComments: Map[String, String] = Map.empty
) {
    def getFullName(): String = {
        s"${catalog}.${schema}.${table}"
    }

    def getSchemaInfo(): SchemaInfo = {
        SchemaInfo(catalog, schema)
    }
}
