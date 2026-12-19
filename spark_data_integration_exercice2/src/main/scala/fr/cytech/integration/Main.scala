package fr.cytech.integration

object Main {
  def main(args: Array[String]): Unit = {
    val request = JobRequest.parse(args.toList)
    val bucket = SparkRuntime.required("S3_BUCKET")
    val spark = SparkRuntime.session()

    try Jobs.execute(spark, bucket, request)
    finally spark.stop()
  }
}
