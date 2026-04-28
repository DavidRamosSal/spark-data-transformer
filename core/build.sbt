name := "spark-data-transformer-core"
version := "1.0.0"
scalaVersion := "2.13.18"

val SparkVersion: String = "4.1.1"
val SttpVersion: String = "4.0.21"

libraryDependencies += "com.softwaremill.sttp.client4" %% "core" % SttpVersion
libraryDependencies += "org.apache.spark" %% "spark-connect-client-jvm" % SparkVersion
