package fr.cytech.integration

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.logging.log4j.LogManager

sealed trait JobMode
object JobMode {
  case object Profile extends JobMode
  case object Audit extends JobMode
  case object Check extends JobMode
  case object Clean extends JobMode
  case object Run extends JobMode
}

final case class JobRequest(mode: JobMode, months: Vector[String])

object JobRequest {
  import JobMode._

  def parse(args: List[String]): JobRequest = {
    val (mode, months) = args match {
      case "profile" :: first :: rest => (Profile, first :: rest)
      case "audit" :: first :: rest => (Audit, first :: rest)
      case "check" :: first :: rest => (Check, first :: rest)
      case "clean" :: first :: rest => (Clean, first :: rest)
      case "run" :: first :: rest => (Run, first :: rest)
      case _ => throw new IllegalArgumentException(
        "Usage : profile|audit|check|clean|run YYYY-MM [YYYY-MM ...]")
    }

    require(months.forall(_.matches("[0-9]{4}-(0[1-9]|1[0-2])")),
      "Format attendu : YYYY-MM")
    JobRequest(mode, months.toVector.distinct)
  }
}

object Jobs {
  import JobMode._

  private val log = LogManager.getLogger(getClass)

  def execute(spark: SparkSession, bucket: String, request: JobRequest): Unit =
    EtlRun.modeFor(request.mode) match {
      case Some(mode) =>
        EtlRun.tracked(mode, request.months, spark.sparkContext.applicationId) {
          run => executeJob(spark, bucket, request, Some(run))
        }
      case None => executeJob(spark, bucket, request, None)
    }

  private def executeJob(
      spark: SparkSession,
      bucket: String,
      request: JobRequest,
      audit: Option[EtlRun]
  ): Unit = {
    val frames = request.months.map { month =>
      val path = s"s3a://$bucket/nyc_raw/yellow_tripdata_$month.parquet"
      val raw = spark.read.parquet(path)
      log.info(s"Lecture : $path")

      val normalized = request.mode match {
        case Check | Clean | Run => TaxiSchema.normalize(raw, month)
        case Profile | Audit =>
          log.info(s"Schema : $month")
          raw.printSchema()
          raw
      }

      normalized.withColumn("_source_month", lit(month))
    }

    val data = frames.reduce((left, right) => left.unionByName(right, true))
      .persist(StorageLevel.MEMORY_AND_DISK)

    try {
      request.mode match {
        case Profile => TaxiExploration.profile(data)
        case Audit => TaxiExploration.audit(data)
        case Check => QualityPipeline.clean(
          spark, data, bucket, request.months, writeLake = false)
        case Clean => QualityPipeline.clean(
          spark, data, bucket, request.months, audit = audit)
        case Run => QualityPipeline.clean(
          spark, data, bucket, request.months,
          writeWarehouse = true, audit = audit)
      }
    } finally {
      data.unpersist()
    }
  }
}
