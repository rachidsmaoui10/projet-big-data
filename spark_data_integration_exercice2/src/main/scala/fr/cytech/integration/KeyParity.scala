package fr.cytech.integration

import java.time.YearMonth
import org.apache.logging.log4j.LogManager
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

final case class KeyParityResult(
    lakeRows: Long,
    warehouseRows: Long,
    mismatchedKeys: Long,
    invalidKeys: Long
) {
  def matches: Boolean =
    lakeRows == warehouseRows && mismatchedKeys == 0L && invalidKeys == 0L
}

object KeyParity {
  private val log = LogManager.getLogger(getClass)

  // Comparaison exacte des multisets, y compris les occurrences identiques.
  // Une seule aggregation distribuee, sans rapatrier les cles au driver.
  def compare(lake: DataFrame, warehouse: DataFrame): KeyParityResult = {
    val key = col(TripIdentity.columnName)
    val counts = lake.select(
      key, lit(1L).alias("lake_n"), lit(0L).alias("sql_n")
    ).unionByName(warehouse.select(
      key, lit(0L).alias("lake_n"), lit(1L).alias("sql_n")
    )).groupBy(key).agg(
      sum("lake_n").alias("lake_n"),
      sum("sql_n").alias("sql_n")
    )

    val stats = counts.agg(
      coalesce(sum("lake_n"), lit(0L)).alias("lake_rows"),
      coalesce(sum("sql_n"), lit(0L)).alias("sql_rows"),
      count(when(col("lake_n") =!= col("sql_n"), lit(1)))
        .alias("mismatched_keys"),
      count(when(
        key.isNull || !key.rlike(TripIdentity.keyPattern), lit(1)
      )).alias("invalid_keys")
    ).first()

    KeyParityResult(
      stats.getAs[Long]("lake_rows"),
      stats.getAs[Long]("sql_rows"),
      stats.getAs[Long]("mismatched_keys"),
      stats.getAs[Long]("invalid_keys")
    )
  }

  def verify(spark: SparkSession, bucket: String, months: Vector[String]): Unit = {
    val host = SparkRuntime.required("POSTGRES_HOST")
    val port = SparkRuntime.required("POSTGRES_PORT")
    val database = SparkRuntime.required("POSTGRES_DB")
    val user = SparkRuntime.required("POSTGRES_USER")
    val password = SparkRuntime.required("POSTGRES_PASSWORD")
    val url = s"jdbc:postgresql://$host:$port/$database"

    months.foreach { month =>
      val date = YearMonth.parse(month).atDay(1).toString
      val path = s"s3a://$bucket/nyc_processed/source_month=$month"
      val lake = spark.read.parquet(path)
      val warehouse = spark.read.format("jdbc")
        .option("url", url)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "10000")
        .option("query",
          s"SELECT trip_key FROM dw.fact_trip WHERE source_month = DATE '$date'")
        .load()

      val result = compare(lake, warehouse)
      log.info(s"$month : $result")
      require(result.matches, s"Discordance des trip_key pour $month")
    }
    log.info("Parite exacte des empreintes RustFS / PostgreSQL validee")
  }

  def main(args: Array[String]): Unit = {
    val request = JobRequest.parse("check" :: args.toList)
    val bucket = SparkRuntime.required("S3_BUCKET")
    val spark = SparkRuntime.session()
    try verify(spark, bucket, request.months)
    finally spark.stop()
  }
}
