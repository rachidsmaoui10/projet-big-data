package fr.cytech.integration

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.logging.log4j.LogManager

object TaxiExploration {
  private val log = LogManager.getLogger(getClass)

  def audit(df: DataFrame): Unit = {
    log.info("\n=== AUDIT PAR TYPE DE PAIEMENT ===")

    val nullableColumns = Seq(
      "passenger_count", "RatecodeID",
      "store_and_fwd_flag", "congestion_surcharge",
      "Airport_fee"
    )

    val allMissing = nullableColumns
      .map(name => col(name).isNull)
      .reduce(_ && _)

    df.groupBy("payment_type").agg(
      count(lit(1)).alias("total"),
      count(when(allMissing, 1)).alias("cinq_nulls"),
      count(when(col("fare_amount") < 0, 1)).alias("tarif_negatif"),
      count(when(col("total_amount") < 0, 1)).alias("total_negatif"),
      count(when(col("trip_distance") === 0, 1)).alias("distance_zero")
    ).orderBy("payment_type").show(false)

    log.info("\n=== VALEURS EXTREMES ===")

    df.agg(
      count(when(col("trip_distance") > 500, 1))
        .alias("distance_sup_500"),
      count(when(abs(col("total_amount")) > 1000, 1))
        .alias("total_sup_1000"),
      count(when(abs(col("fare_amount")) > 1000, 1))
        .alias("tarif_sup_1000"),
      count(when(expr(
        "timestampdiff(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime) > 86400"
      ), 1)).alias("duree_sup_24h")
    ).show(false)
  }

  def profile(df: DataFrame): Unit = {
    log.info("\n=== NOMBRE DE TRAJETS PAR FICHIER ===")
    df.groupBy("_source_month")
      .count()
      .orderBy("_source_month")
      .show(false)

    log.info("\n=== VALEURS MANQUANTES ===")

    val nullCounts = df.columns.toVector.map { name =>
      count(when(col(name).isNull, lit(1))).alias(name)
    }

    val result =
      df.agg(nullCounts.head, nullCounts.tail: _*).first()

    df.columns.foreach { name =>
      log.info(s"$name : ${result.getAs[Long](name)}")
    }

    log.info("\n=== CODES CATEGORIELS ===")

    Seq("VendorID", "RatecodeID", "payment_type",
      "store_and_fwd_flag").foreach { name =>
      df.columns.find(_.equalsIgnoreCase(name)).foreach { actual =>
        log.info(s"\nColonne : $actual")
        df.groupBy(actual)
          .count()
          .orderBy(desc("count"))
          .show(30, false)
      }
    }

    log.info("\n=== STATISTIQUES NUMERIQUES ===")

    val numeric = df.schema.fields.filter { field =>
      Set("integer", "long", "double", "float", "short", "byte")
        .contains(field.dataType.typeName) ||
        field.dataType.typeName.startsWith("decimal")
    }

    numeric.foreach { field =>
      val name = field.name
      val value = col(name)

      val stats = df.agg(
        min(value).alias("minimum"),
        max(value).alias("maximum"),
        count(when(value < 0, lit(1))).alias("negatifs"),
        count(when(value === 0, lit(1))).alias("zeros")
      ).first()

      log.info(s"$name : min=${stats.getAs[Any]("minimum")}, max=${stats.getAs[Any]("maximum")}, " +
        s"negatifs=${stats.getAs[Long]("negatifs")}, zeros=${stats.getAs[Long]("zeros")}")
    }

    log.info("\n=== COHERENCE TEMPORELLE ===")

    df.agg(
      min("tpep_pickup_datetime").alias("pickup_min"),
      max("tpep_pickup_datetime").alias("pickup_max"),
      count(when(
        col("tpep_dropoff_datetime") <= col("tpep_pickup_datetime"),
        lit(1)
      )).alias("durees_non_positives")
    ).show(false)
  }
}
