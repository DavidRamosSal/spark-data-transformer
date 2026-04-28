package data.info


case class EnvironmentInfo(
    sparkHost: String,
    sparkPort: Int,
    ucUrl: String,
    ucToken: String,
    ucTokenType: String,
    ucCatalog: String,
    ucSchema: String,
    fullRowCount: Boolean,
)
