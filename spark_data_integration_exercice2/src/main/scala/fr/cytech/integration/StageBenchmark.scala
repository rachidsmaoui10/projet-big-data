package fr.cytech.integration

import org.apache.spark.sql.functions._

// Lecture seule du lac; seuls les stages SQL ephemeres sont crees.
object StageBenchmark {
  def main(args: Array[String]): Unit = {
    val request = JobRequest.parse("check" :: args.toList)
    require(request.months.size == 1, "Un seul mois par benchmark")
    val month = request.months.head
    val bucket = SparkRuntime.required("S3_BUCKET")
    val spark = SparkRuntime.session()
    try {
      val path = s"s3a://$bucket/nyc_processed/source_month=$month"
      val valid = spark.read.parquet(path)
        .withColumn("_source_month", lit(month))
      val expected = valid.count()
      WarehousePipeline.benchmarkStage(valid, month, expected)
    } finally spark.stop()
  }
}
