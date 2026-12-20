package fr.cytech.integration

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class MainSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private val zones = Set(1, 2, 132, 138, 264, 265)

  override def beforeAll(): Unit = {
    super.beforeAll()

    spark = SparkSession.builder()
      .appName("TaxiQualityTests")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", SparkRuntime.civilTimeZone)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      super.afterAll()
    }
  }

  private def base: DataFrame = {
    val columns = Vector(
      lit(1).alias("VendorID"),
      lit("2025-01-15 12:00:00").cast("timestamp_ntz")
        .alias("tpep_pickup_datetime"),
      lit("2025-01-15 12:15:00").cast("timestamp_ntz")
        .alias("tpep_dropoff_datetime"),
      lit(1L).alias("passenger_count"),
      lit(4.0).alias("trip_distance"),
      lit(1L).alias("RatecodeID"),
      lit("N").alias("store_and_fwd_flag"),
      lit(1).alias("PULocationID"),
      lit(2).alias("DOLocationID"),
      lit(1L).alias("payment_type"),
      lit("2025-01").alias("_source_month")
    )

    val money = TaxiQuality.moneyColumns.map { name =>
      lit(
        if (Set("fare_amount", "total_amount").contains(name))
          20.0 else 0.0
      ).alias(name)
    }

    spark.range(1).select((columns ++ money): _*)
  }

  private def errors(df: DataFrame): Set[String] =
    TaxiQuality.validate(df, zones)
      .select("_errors").first()
      .getSeq[String](0).toSet

  test("Un trajet valide est accepte") {
    assert(errors(base).isEmpty)
  }

  test("Les champs nulls des Flex Fare sont acceptes") {
    val flex = base
      .withColumn("payment_type", lit(0L))
      .withColumn("passenger_count", lit(null).cast("long"))
      .withColumn("RatecodeID", lit(null).cast("long"))
      .withColumn("store_and_fwd_flag", lit(null).cast("string"))
      .withColumn("congestion_surcharge", lit(null).cast("double"))
      .withColumn("Airport_fee", lit(null).cast("double"))

    assert(errors(flex).isEmpty)
  }

  test("Les champs manquants hors Flex Fare sont rejetes") {
    assert(errors(base.withColumn(
      "passenger_count", lit(null).cast("long")
    )).contains("passenger_count"))
  }

  test("Les codes invalides sont rejetes") {
    val invalid = base
      .withColumn("VendorID", lit(99))
      .withColumn("RatecodeID", lit(8L))
      .withColumn("payment_type", lit(12L))
      .withColumn("store_and_fwd_flag", lit("X"))

    assert(Set("VendorID", "RatecodeID", "payment_type",
      "store_and_fwd_flag").subsetOf(errors(invalid)))
  }

  test("Les zones inconnues du referentiel sont rejetees") {
    val invalid = base
      .withColumn("PULocationID", lit(999))
      .withColumn("DOLocationID", lit(-1))

    assert(Set("PULocationID", "DOLocationID")
      .subsetOf(errors(invalid)))
  }

  test("Les codes officiels inconnus restent acceptes") {
    val unknown = base
      .withColumn("RatecodeID", lit(99L))
      .withColumn("DOLocationID", lit(265))

    assert(errors(unknown).isEmpty)
  }

  test("Les distances invalides sont rejetees") {
    Seq(-1.0, 501.0, Double.NaN, Double.PositiveInfinity)
      .foreach { value =>
        assert(errors(base.withColumn(
          "trip_distance", lit(value)
        )).contains("trip_distance"))
      }
  }

  test("Toutes les colonnes monetaires sont controlees") {
    TaxiQuality.moneyColumns.foreach { name =>
      assert(errors(base.withColumn(
        name, lit(Double.NaN)
      )).contains(name))
    }
  }

  test("Une duree negative est rejetee") {
    val invalid = base.withColumn(
      "tpep_dropoff_datetime",
      lit("2025-01-15 11:00:00").cast("timestamp_ntz")
    )

    assert(errors(invalid).contains("tpep_dropoff_datetime"))
  }

  test("Durees civiles exactes aux changements d heure de mars et novembre") {
    val cases = Vector(
      ("2025-03", "2025-03-09 02:30:00", "2025-03-09 03:29:37", 2, 3),
      ("2025-11", "2025-11-02 01:30:00", "2025-11-02 02:29:37", 1, 2)
    )
    cases.foreach { case (month, pickup, dropoff, puHour, doHour) =>
      val raw = base
        .withColumn("_source_month", lit(month))
        .withColumn("tpep_pickup_datetime", lit(pickup).cast("timestamp_ntz"))
        .withColumn("tpep_dropoff_datetime", lit(dropoff).cast("timestamp_ntz"))
      val validated = TaxiQuality.validate(raw, zones)
      val quality = validated.first()
      assert(quality.getAs[Long]("duration_seconds") == 3577L)
      assert(quality.getSeq[String](quality.fieldIndex("_errors")).isEmpty)
      assert(quality.getAs[Boolean]("is_ml_eligible"))
      val fact = WarehousePipeline.transform(validated).first()
      assert(fact.getAs[String]("pickup_datetime") == pickup)
      assert(fact.getAs[String]("dropoff_datetime") == dropoff)
      assert(fact.getAs[Short]("pickup_hour") == puHour.toShort)
      assert(fact.getAs[Short]("dropoff_hour") == doHour.toShort)
      assert(fact.getAs[String]("trip_key") == quality.getAs[String]("trip_key"))
    }
  }

  test("Les montants extremes sont rejetes") {
    assert(errors(base.withColumn(
      "total_amount", lit(5000.0)
    )).contains("total_amount"))
  }

  test("Les ajustements negatifs sont conserves mais exclus du ML") {
    val adjustment = base
      .withColumn("total_amount", lit(-20.0))

    val result = TaxiQuality.validate(adjustment, zones)

    assert(errors(adjustment).isEmpty)
    assert(!result.select("is_ml_eligible").first().getBoolean(0))
    assert(result.select("_flags").first()
      .getSeq[String](0).contains("SIGNED_AMOUNT"))
  }

  test("Une colonne obligatoire manquante invalide le schema") {
    intercept[IllegalArgumentException] {
      TaxiQuality.validate(base.drop("VendorID"), zones)
    }
  }

  test("Transformation OLAP des dates et des mesures") {
    val validated = TaxiQuality.validate(base, zones)
    val result = WarehousePipeline.transform(validated).first()

    assert(result.getAs[String]("source_month") == "2025-01-01")
    assert(result.getAs[String]("pickup_date") == "2025-01-15")
    assert(result.getAs[Short]("pickup_hour") == 12)

    assert(result.getAs[java.math.BigDecimal]("total_amount")
      .compareTo(new java.math.BigDecimal("20.00")) == 0)
  }

  test("Transformation OLAP avec valeurs nulles Flex Fare") {
    val flex = base
      .withColumn("payment_type", lit(0L))
      .withColumn("passenger_count", lit(null).cast("long"))

    val validated = TaxiQuality.validate(flex, zones)
    val result = WarehousePipeline.transform(validated).first()

    assert(result.isNullAt(result.fieldIndex("passenger_count")))
    assert(result.getAs[Short]("payment_type_id") == 0)
  }


  private def historicalRaw: DataFrame = base.drop("_source_month")
    .withColumn("tpep_pickup_datetime",
      lit("2024-12-15 12:00:00").cast("timestamp_ntz"))
    .withColumn("tpep_dropoff_datetime",
      lit("2024-12-15 12:15:00").cast("timestamp_ntz"))

  test("Schema 2024 sans CBD : NULL conserve dans les deux branches") {
    val normalized = TaxiSchema.normalize(
      historicalRaw.drop("cbd_congestion_fee"), "2024-12")
    val validated = TaxiQuality.validate(
      normalized.withColumn("_source_month", lit("2024-12")), zones)
    val row = validated.first()

    assert(row.getSeq[String](row.fieldIndex("_errors")).isEmpty)
    assert(row.isNullAt(row.fieldIndex("cbd_congestion_fee")))
    assert(row.getSeq[String](row.fieldIndex("_flags"))
      .contains("CBD_NOT_APPLICABLE"))
    assert(row.getAs[Boolean]("is_ml_eligible"))

    val olap = WarehousePipeline.transform(validated).first()
    assert(olap.isNullAt(olap.fieldIndex("cbd_congestion_fee")))
    assert(olap.getAs[String]("source_month") == "2024-12-01")
  }

  test("Schema 2025 sans CBD : colonne obligatoire") {
    intercept[IllegalArgumentException] {
      TaxiSchema.normalize(
        base.drop("_source_month", "cbd_congestion_fee"), "2025-01")
    }
  }

  test("Valeur CBD NULL en 2025 : rejet de la ligne") {
    assert(errors(base.withColumn(
      "cbd_congestion_fee", lit(null).cast("double")))
      .contains("cbd_congestion_fee"))
  }

  test("Colonne obligatoire absente en 2024 : schema rejete") {
    intercept[IllegalArgumentException] {
      TaxiSchema.normalize(historicalRaw.drop("VendorID"), "2024-12")
    }
  }

  test("Casse, colonnes supplementaires et types numeriques compatibles") {
    val raw = base.drop("_source_month")
      .withColumnRenamed("Airport_fee", "airport_fee")
      .withColumn("VendorID", lit(1L))
      .withColumn("passenger_count", lit(1.0))
      .withColumn("new_field", lit("ignore"))
    val normalized = TaxiSchema.normalize(raw, "2025-01")
    assert(normalized.columns.toVector == TaxiSchema.columns)
    assert(normalized.schema("VendorID").dataType.typeName == "integer")
    assert(normalized.schema("passenger_count").dataType.typeName == "long")
    assert(errors(normalized.withColumn("_source_month", lit("2025-01")))
      .isEmpty)
  }

  test("Conversion fractionnaire en entier : refusee") {
    intercept[IllegalArgumentException] {
      TaxiSchema.normalize(base.drop("_source_month")
        .withColumn("RatecodeID", lit(1.5)), "2025-01")
    }
  }

  test("Conversion en entier hors plage : refusee") {
    intercept[IllegalArgumentException] {
      TaxiSchema.normalize(base.drop("_source_month")
        .withColumn("VendorID", lit(Long.MaxValue)), "2025-01")
    }
  }

  test("Type texte incompatible avec identifiant numerique : refuse") {
    intercept[IllegalArgumentException] {
      TaxiSchema.normalize(base.drop("_source_month")
        .withColumn("VendorID", lit("1")), "2025-01")
    }
  }

  test("Deux colonnes de meme nom sans tenir compte de la casse : refusees") {
    intercept[IllegalArgumentException] {
      val raw = base.drop("_source_month")
        .select(col("*"), col("VendorID").alias("vendorid"))
      TaxiSchema.normalize(raw, "2025-01")
    }
  }


  private def fingerprint(df: DataFrame): String =
    TaxiQuality.validate(df, zones)
      .select(TripIdentity.columnName).first().getString(0)

  test("trip_key stable independamment de l'ordre des colonnes et partitions") {
    val expected = fingerprint(base)
    val reordered = base.select(base.columns.reverse.map(col): _*)
      .repartition(2)
    assert(expected.matches(TripIdentity.keyPattern))
    assert(fingerprint(reordered) == expected)
  }

  test("trip_key distingue un changement de montant ou de mois source") {
    val key = fingerprint(base)
    assert(fingerprint(base.withColumn("total_amount", lit(21.0))) != key)
    assert(fingerprint(base.withColumn("_source_month", lit("2025-02"))) != key)
  }

  test("trip_key distingue les positions des valeurs nulles et le zero") {
    val flex = base.withColumn("payment_type", lit(0L))
      .withColumn("congestion_surcharge", lit(0.0))
      .withColumn("Airport_fee", lit(0.0))
    val a = flex.withColumn("congestion_surcharge", lit(null).cast("double"))
    val b = flex.withColumn("Airport_fee", lit(null).cast("double"))
    assert(errors(a).isEmpty && errors(b).isEmpty)
    assert(fingerprint(a) != fingerprint(b))
    assert(fingerprint(a) != fingerprint(flex))
  }

  test("trip_key distingue les fractions de seconde des dates locales") {
    val a = base.withColumn("tpep_pickup_datetime",
      lit("2025-01-15 12:00:00.000001").cast("timestamp_ntz"))
    val b = base.withColumn("tpep_pickup_datetime",
      lit("2025-01-15 12:00:00.000002").cast("timestamp_ntz"))
    assert(fingerprint(a) != fingerprint(b))
  }

  test("Deux enregistrements identiques conservent leurs deux occurrences") {
    val duplicates = TaxiQuality.validate(base.unionByName(base), zones)
    assert(duplicates.count() == 2L)
    assert(duplicates.select(TripIdentity.columnName).distinct().count() == 1L)
    assert(WarehousePipeline.transform(duplicates).count() == 2L)
  }

  test("trip_key identique dans le Parquet nettoye et la transformation OLAP") {
    val validated = TaxiQuality.validate(base, zones)
    val lake = validated.drop("_errors", "_source_month")
      .select(TripIdentity.columnName).first().getString(0)
    val warehouse = WarehousePipeline.transform(validated)
      .select(TripIdentity.columnName).first().getString(0)
    assert(lake == warehouse)
  }

  test("trip_key invariant a une normalisation numerique exacte") {
    val normalized = TaxiSchema.normalize(base.drop("_source_month")
      .withColumn("VendorID", lit(1L))
      .withColumnRenamed("Airport_fee", "airport_fee"), "2025-01")
      .withColumn("_source_month", lit("2025-01"))
    assert(fingerprint(normalized) == fingerprint(base))
  }


  test("La reconciliation accepte les multisets identiques, y compris doublons") {
    val valid = TaxiQuality.validate(base.unionByName(base), zones)
    val warehouse = WarehousePipeline.transform(valid)
    assert(KeyParity.compare(valid, warehouse) == KeyParityResult(2, 2, 0, 0))
  }

  test("La reconciliation detecte des occurrences differentes a effectif egal") {
    val a = TaxiQuality.validate(base, zones)
    val b = TaxiQuality.validate(
      base.withColumn("total_amount", lit(21.0)), zones)
    val result = KeyParity.compare(a.unionByName(a), a.unionByName(b))
    assert(result == KeyParityResult(2, 2, 2, 0))
    assert(!result.matches)
  }

  test("La reconciliation refuse les empreintes nulles meme identiques") {
    val invalid = TaxiQuality.validate(base, zones)
      .withColumn(TripIdentity.columnName, lit(null).cast("string"))
    val result = KeyParity.compare(invalid, invalid)
    assert(result == KeyParityResult(1, 1, 0, 1))
    assert(!result.matches)
  }

}
