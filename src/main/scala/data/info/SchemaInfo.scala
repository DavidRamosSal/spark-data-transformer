package data.info


final case class SchemaInfo(
    catalog: String,
    schema: String,
) {
    def getFullName(): String = {
        s"${catalog}.${schema}"
    }
}
