package data.info


final case class EnvironmentInfo(
    sparkHost: String,
    sparkPort: Int,
    ucUrl: String,
    ucToken: String,
    ucTokenType: String,
    ucCatalog: String,
    fullRowCount: Boolean,
)
