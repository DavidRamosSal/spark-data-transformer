package data.info.procem

import data.info.SchemaInfo


case class ProcemInfo(
    inputPathBase: String,
    metadataPath: String,
    schemaInfo: SchemaInfo,
)
