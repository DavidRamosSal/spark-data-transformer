package data.info


final case class SparkInfo(
    address: String,
    port: Int
) {
    def getUrl(): String = {
        s"sc://${address}:${port}"
    }
}
