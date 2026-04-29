package data.info


case class SchemaInfo(
    catalog: String,
    schema: String,
) {
    def getFullName(): String = {
        s"${catalog}.${schema}"
    }
}
