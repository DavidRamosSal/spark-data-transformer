package data.info

object Constants {
    val logPrefix: String = "DataTransformer: "

    val procemPowerQualityType: String     = "procem-power-quality"
    val procemElectricityPriceType: String = "procem-electricity-price"
    val procemSolarInverterType: String    = "procem-solar-inverter"
    val procemWeatherType: String          = "procem-weather"
    val sechaPowerQualityType: String      = "secha-power-quality"
    val kempowerEVTransactionsType: String = "kempower-ev-transactions"
    val supportedTypes: Seq[String]        = Seq(
        procemPowerQualityType,
        procemElectricityPriceType,
        procemSolarInverterType,
        procemWeatherType,
        sechaPowerQualityType,
        kempowerEVTransactionsType
    )

    val sparkHostEnvVar: String       = "SPARK_HOST"
    val sparkPortEnvVar: String       = "SPARK_PORT"
    val ucUrlEnvVar: String           = "UC_URL"
    val ucTokenEnvVar: String         = "UC_TOKEN"
    val ucTokenTypeEnvVar: String     = "UC_TOKEN_TYPE"
    val ucCatalogEnvVar: String       = "UC_CATALOG"
    val verboseRowCountEnvVar: String = "VERBOSE_ROW_COUNT"

    val comma: String              = ","
    val curlyBracketOpen: String   = "{"
    val curlyBracketClose: String  = "}"
    val squareBracketOpen: String  = "["
    val squareBracketClose: String = "]"

    val defaultTokenType: String     = "Bearer"
    val defaultFullRowCount: Boolean = false
    val bronzeSchemaName: String     = "bronze"
}
