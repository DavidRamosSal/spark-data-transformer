package data.info.procem

import data.info.SchemaInfo

final case class ProcemInfo(
    inputPathBase: String,
    metadataPath: String,
    consideredIds: Option[Seq[Range]],
    schemaInfo: SchemaInfo
)
