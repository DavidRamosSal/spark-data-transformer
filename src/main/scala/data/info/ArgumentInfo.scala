package data.info

final case class ArgumentInfo(
    dataType: String,
    dateString: Option[String],
    inputPathBase: String,
    tableDescriptionPath: Option[String],
    metadataPath: Option[String],
    consideredIds: Option[String],
    inputFileName: Option[String],
    helpRequested: Boolean
)
