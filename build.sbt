name         := "spark-data-transformer"
version      := "0.3.1"
scalaVersion := "2.13.18"

val MainClass: String = "data.app.DataTransformer"

val SparkVersion: String     = "4.1.1"
val SttpVersion: String      = "4.0.21"
val scapeGoatVersion: String = "3.3.4"

libraryDependencies += "com.softwaremill.sttp.client4" %% "core"                     % SttpVersion
libraryDependencies += "org.apache.spark"              %% "spark-connect-client-jvm" % SparkVersion
libraryDependencies += "org.apache.spark"              %% "spark-sql"                % SparkVersion % Test
libraryDependencies += "org.scalatest"                 %% "scalatest"                % "3.2.20"     % Test
addCompilerPlugin(
    "com.sksamuel.scapegoat" % s"scalac-scapegoat-plugin_2.13.18" % scapeGoatVersion
)

coverageScalacPluginVersion := "2.5.2"
addCommandAlias("testCoverage", ";coverage;test;coverageReport;coverageOff")

Compile / run / mainClass := Some(MainClass)
Compile / scalacOptions += "-Xlint"
Compile / scalacOptions += "-P:scapegoat:dataDir:target/scapegoat"
Compile / unmanagedResources += baseDirectory.value / "src/main/scala/data/transformer/procem/Electrix_measurements_extended.csv"
Test / classLoaderLayeringStrategy := ClassLoaderLayeringStrategy.Flat
Test / parallelExecution           := false
Test / fork                        := true
Test / fullClasspath ~= { cp =>
    cp.filterNot(entry => entry.data.getName.startsWith("spark-connect-shims_2.13"))
}
Test / envVars ++= Map(
    "SPARK_LOCAL_IP"       -> "127.0.0.1",
    "SPARK_LOCAL_HOSTNAME" -> "localhost"
)

coverageFailOnMinimum      := false
coverageMinimumStmtTotal   := 70
coverageMinimumBranchTotal := 5
coverageHighlighting       := true

assembly / mainClass             := Some(MainClass)
assembly / assemblyJarName       := s"${name.value}-${version.value}.jar"
assembly / assemblyMergeStrategy := {
    case "module-info.class"                                                       => MergeStrategy.discard
    case "META-INF/org/apache/logging/log4j/core/config/plugins/Log4j2Plugins.dat" =>
        MergeStrategy.discard
    case path
        if path.startsWith("META-INF/versions/") && path.endsWith(
            "/module-info.class"
        ) =>
        MergeStrategy.discard
    case path => (assembly / assemblyMergeStrategy).value(path)
}
