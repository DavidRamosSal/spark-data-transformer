package data.testsupport

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.Suite
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.config.Configurator

trait SparkLocalSession extends BeforeAndAfterAll { this: Suite =>
    Configurator.setRootLevel(Level.WARN)
    Configurator.setLevel("org.apache.hadoop.util.NativeCodeLoader", Level.ERROR)
    Configurator.setLevel("org.apache.spark.sql.execution.streaming.sinks.FileStreamSink", Level.ERROR)

    protected lazy val spark: SparkSession = SparkSession
        .builder()
        .appName("spark-data-transformer-tests")
        .master("local[1]")
        .config("spark.api.mode", "classic")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.debug.maxToStringFields", 1000)
        .getOrCreate()

    override protected def afterAll(): Unit = {
        try {
            spark.stop()
        } finally {
            super.afterAll()
        }
    }
}
