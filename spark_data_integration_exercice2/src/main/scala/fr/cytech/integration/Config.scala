package fr.cytech.integration

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.config.Configurator

object SparkRuntime {
  private val log = LogManager.getLogger(getClass)

  def required(name: String): String =
    sys.env.get(name).filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(s"Variable manquante : $name")
    }

  // Les options de spark-submit et de spark-defaults.conf sont prioritaires.
  // La valeur locale est un secours pour sbt run sur la machine de travail.
  def configure(conf: SparkConf, fallbackMaster: Option[String]): SparkConf = {
    conf.setIfMissing("spark.app.name", "NYC Taxi Data Integration")
    conf.setIfMissing("spark.master",
      fallbackMaster.filter(_.nonEmpty).getOrElse("local[3]"))
    conf.setIfMissing("spark.ui.enabled", "true")

    if (conf.getOption("spark.master").exists(_.startsWith("local"))) {
      conf.setIfMissing("spark.sql.shuffle.partitions", "12")
    }

    conf
  }

  def session(): SparkSession = {
    val endpoint = required("S3_ENDPOINT")
    val conf = configure(new SparkConf(), sys.env.get("SPARK_MASTER"))

    val spark = SparkSession.builder()
      .config(conf)
      .config("spark.sql.session.timeZone", "America/New_York")
      .config("spark.hadoop.fs.s3a.endpoint", endpoint)
      .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled",
        endpoint.startsWith("https://").toString)
      .config("spark.hadoop.fs.s3a.access.key",
        required("RUSTFS_ACCESS_KEY"))
      .config("spark.hadoop.fs.s3a.secret.key",
        required("RUSTFS_SECRET_KEY"))
      .config("spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    Configurator.setLevel("fr.cytech.integration", Level.INFO)
    log.info(s"Spark master : ${spark.sparkContext.master}")
    log.info(s"Spark UI : ${spark.sparkContext.uiWebUrl.getOrElse("desactivee")}")
    spark
  }
}
