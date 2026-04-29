package data.info


case class SparkInfo(
    address: String,
    port: Int
) {
    def getUrl(): String = {
        s"sc://${address}:${port}"
    }
}
