package fr.cytech.integration

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.logging.log4j.LogManager

object QualityPipeline {
  private val log = LogManager.getLogger(getClass)

  def validateZoneIds(ids: Seq[Int]): Set[Int] = {
    require(ids.sorted == (1 to 265).toVector,
      "Referentiel TLC incomplet ou duplique")
    ids.toSet
  }

  def loadZoneIds(spark: SparkSession, bucket: String): Set[Int] = {
    val path = s"s3a://$bucket/nyc_reference/taxi_zone_lookup.csv"
    val rows = spark.read
      .option("header", "true")
      .option("mode", "FAILFAST")
      .csv(path)
      .select(expr("try_cast(LocationID AS INT)").alias("id"))
      .collect()

    require(rows.forall(r => !r.isNullAt(0)),
      "Identifiant de zone manquant ou invalide")
    val ids = validateZoneIds(rows.map(_.getInt(0)).toVector)
    log.info(s"Referentiel RustFS valide : ${ids.size} zones")
    ids
  }

  def clean(
    spark: SparkSession,
    input: DataFrame,
    bucket: String,
    months: Vector[String],
    writeWarehouse: Boolean = false,
    writeLake: Boolean = true,
    audit: Option[EtlRun] = None
  ): Unit = {

    require(writeLake || !writeWarehouse, "Publication SQL sans branche 1 interdite")
    require(writeLake == audit.nonEmpty, "Journal ETL requis pour les ecritures")
    val zoneIds = loadZoneIds(spark, bucket)

    val checked = TaxiQuality.validate(input, zoneIds)
      .persist(StorageLevel.MEMORY_AND_DISK)

    try {
      val stats = checked.groupBy("_source_month").agg(
        count(lit(1)).alias("total"),
        sum(when(size(col("_errors")) === 0, 1L)
          .otherwise(0L)).alias("valid"),
        sum(when(size(col("_errors")) > 0, 1L)
          .otherwise(0L)).alias("rejected"),
        sum(when(col("is_ml_eligible"), 1L)
          .otherwise(0L)).alias("ml_eligible"),
        count(when(col(TaxiSchema.cbdColumn).isNull, lit(1)))
          .alias("cbd_null"),
        count(when(
          col(TripIdentity.columnName).rlike(TripIdentity.keyPattern),
          lit(1)
        )).alias("keys_valid")
      ).collect()

      input.unpersist()

      val statsByMonth = stats.map(row =>
        row.getAs[String]("_source_month") -> row).toMap
      require(statsByMonth.keySet == months.toSet, "Statistiques mensuelles incompletes")

      months.foreach { month =>
        val summary = statsByMonth(month)
        val counts = EtlCounts(
          summary.getAs[Long]("total"),
          summary.getAs[Long]("valid"),
          summary.getAs[Long]("rejected"),
          summary.getAs[Long]("ml_eligible")
        )
        audit.foreach(_.recordQuality(month, counts))
      }

      log.info("\n=== MOTIFS DE REJET ===")

      checked.select(explode(col("_errors")).alias("reason"))
        .groupBy("reason").count()
        .orderBy(desc("count"))
        .show(50, false)

      if (writeLake) log.info("\n=== BRANCHE 1 : PARQUET VERS RUSTFS ===")
      else log.info("\n=== CONTROLE SANS ECRITURE ===")

      months.foreach { month =>
        val summary = statsByMonth(month)

        val total = summary.getAs[Long]("total")
        val validCount = summary.getAs[Long]("valid")
        val rejectedCount = summary.getAs[Long]("rejected")
        val mlCount = summary.getAs[Long]("ml_eligible")

        require(total == validCount + rejectedCount)
        val validKeys = summary.getAs[Long]("keys_valid")
        require(validKeys == total, s"Empreintes invalides pour $month")
        log.info(s"$month : trip_key valides=$validKeys/$total")

        if (writeLake) {
          val selected = checked.filter(
            col("_source_month") === month
          )

          val valid = selected.filter(size(col("_errors")) === 0)
            .drop("_errors", "_source_month")

          val rejected = selected.filter(size(col("_errors")) > 0)
            .drop("_source_month")

          val validPath =
            s"s3a://$bucket/nyc_processed/source_month=$month"

          val rejectedPath =
            s"s3a://$bucket/nyc_rejected/source_month=$month"

          valid.coalesce(3).write.mode("overwrite").parquet(validPath)
          rejected.coalesce(1).write.mode("overwrite").parquet(rejectedPath)

          require(spark.read.parquet(validPath).count() == validCount,
            "Nombre de lignes valides incorrect")

          require(spark.read.parquet(rejectedPath).count() == rejectedCount,
            "Nombre de lignes rejetees incorrect")

          audit.foreach(_.recordLake(month))
        }

        log.info(
          s"$month : total=$total, valides=$validCount, " +
          s"rejets=$rejectedCount, ML=$mlCount"
        )
        val cbdNull = summary.getAs[Long]("cbd_null")
        log.info(s"$month : CBD NULL=$cbdNull/$total")
      }

      if (writeWarehouse) {
        val expected = stats.map { row =>
          row.getAs[String]("_source_month") ->
            row.getAs[Long]("valid")
        }.toMap

        val valid = checked.filter(size(col("_errors")) === 0)

        WarehousePipeline.load(valid, expected, audit)
      }

    } finally {
      checked.unpersist()
    }
  }
}
