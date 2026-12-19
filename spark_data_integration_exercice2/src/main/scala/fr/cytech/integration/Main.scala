package fr.cytech.integration

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object SparkRuntime {

  def required(name: String): String =
    sys.env.get(name).filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(s"Variable manquante : $name")
    }

  def session(): SparkSession = {
    val endpoint = required("S3_ENDPOINT")

    val spark = SparkSession.builder()
      .appName("NYC Taxi Data Integration")
      .master("local[3]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", "12")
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
    spark
  }
}

object Main {

  def main(args: Array[String]): Unit = {
    require(args.length >= 2 && Set("profile", "audit", "clean").contains(args.head),
      "Usage : profile|audit|clean YYYY-MM [YYYY-MM ...]")

    val months = args.tail.toVector.distinct

    require(months.forall(_.matches("[0-9]{4}-(0[1-9]|1[0-2])")),
      "Format attendu : YYYY-MM")

    val bucket = SparkRuntime.required("S3_BUCKET")
    val spark = SparkRuntime.session()

    try {
      val frames = months.map { month =>
        val path =
          s"s3a://$bucket/nyc_raw/yellow_tripdata_$month.parquet"

        val data = spark.read.parquet(path)
        if (args.head == "clean") {
          TaxiQuality.checkSchema(data, withSource = false)
        }


        println(s"\n=== SCHEMA : $month ===")
        data.printSchema()

        data.withColumn("_source_month", lit(month))
      }

      val df = frames.reduce(
        (left, right) => left.unionByName(right, true)
      ).persist(StorageLevel.MEMORY_AND_DISK)

      try {
        if (args.head == "clean") {
          QualityPipeline.clean(spark, df, bucket, months)
          return
        }

        if (args.head == "audit") {
          println("\\n=== AUDIT PAR TYPE DE PAIEMENT ===")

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

          println("\\n=== VALEURS EXTREMES ===")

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

          return
        }

        println("\\n=== NOMBRE DE TRAJETS PAR FICHIER ===")
        df.groupBy("_source_month")
          .count()
          .orderBy("_source_month")
          .show(false)

        println("\n=== VALEURS MANQUANTES ===")

        val nullCounts = df.columns.toVector.map { name =>
          count(when(col(name).isNull, lit(1))).alias(name)
        }

        val result =
          df.agg(nullCounts.head, nullCounts.tail: _*).first()

        df.columns.foreach { name =>
          println(s"$name : ${result.getAs[Long](name)}")
        }

        println("\n=== CODES CATEGORIELS ===")

        Seq("VendorID", "RatecodeID", "payment_type",
          "store_and_fwd_flag").foreach { name =>
          df.columns.find(_.equalsIgnoreCase(name)).foreach { actual =>
            println(s"\nColonne : $actual")
            df.groupBy(actual)
              .count()
              .orderBy(desc("count"))
              .show(30, false)
          }
        }

        println("\n=== STATISTIQUES NUMERIQUES ===")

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

          println(s"$name : min=${stats.get(0)}, max=${stats.get(1)}, " +
            s"negatifs=${stats.get(2)}, zeros=${stats.get(3)}")
        }

        println("\n=== COHERENCE TEMPORELLE ===")

        df.agg(
          min("tpep_pickup_datetime").alias("pickup_min"),
          max("tpep_pickup_datetime").alias("pickup_max"),
          count(when(
            col("tpep_dropoff_datetime") <= col("tpep_pickup_datetime"),
            lit(1)
          )).alias("durees_non_positives")
        ).show(false)

      } finally {
        df.unpersist()
      }
    } finally {
      spark.stop()
    }
  }
}

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.types._

object TaxiQuality {

  val moneyColumns = Vector(
    "fare_amount", "extra", "mta_tax", "tip_amount",
    "tolls_amount", "improvement_surcharge",
    "total_amount", "congestion_surcharge",
    "Airport_fee", "cbd_congestion_fee"
  )

  val expectedSchema: Map[String, DataType] = Map(
    "VendorID" -> IntegerType,
    "tpep_pickup_datetime" -> TimestampNTZType,
    "tpep_dropoff_datetime" -> TimestampNTZType,
    "passenger_count" -> LongType,
    "trip_distance" -> DoubleType,
    "RatecodeID" -> LongType,
    "store_and_fwd_flag" -> StringType,
    "PULocationID" -> IntegerType,
    "DOLocationID" -> IntegerType,
    "payment_type" -> LongType
  ) ++ moneyColumns.map(_ -> DoubleType)

  def checkSchema(df: DataFrame, withSource: Boolean): Unit = {
    val expected =
      if (withSource)
        expectedSchema + ("_source_month" -> StringType)
      else expectedSchema

    val actual = df.schema.fields.map { f =>
      f.name -> f.dataType
    }.toMap

    require(
      actual == expected,
      s"Schema incompatible. Attendu : $expected ; obtenu : $actual"
    )
  }

  def validate(df: DataFrame, zoneIds: Set[Int]): DataFrame = {
    checkSchema(df, withSource = true)
    require(zoneIds.nonEmpty, "Referentiel des zones vide")

    val flex = col("payment_type") === 0
    val pickup = col("tpep_pickup_datetime")
    val dropoff = col("tpep_dropoff_datetime")

    val monthStart = expr(
      "try_cast(concat(_source_month, '-01') AS DATE)"
    )

    val duration = expr(
      "timestampdiff(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime)"
    )

    val zones = zoneIds.toVector.sorted.map(_.asInstanceOf[Any])

    def reason(name: String, valid: Column): Column =
      when(!coalesce(valid, lit(false)), lit(name))

    def optionalFlex(c: Column, valid: Column): Column =
      valid || (flex && c.isNull)

    def finite(c: Column, maximum: Double): Column =
      c.isNotNull && !isnan(c) && abs(c) <= maximum

    val structuralRules = Vector(
      reason("VendorID", col("VendorID").isin(1, 2, 6, 7)),
      reason("payment_type", col("payment_type").isin(0, 1, 2, 3, 4, 5, 6)),

      reason("RatecodeID", optionalFlex(
        col("RatecodeID"),
        col("RatecodeID").isin(1, 2, 3, 4, 5, 6, 99)
      )),

      reason("store_and_fwd_flag", optionalFlex(
        col("store_and_fwd_flag"),
        col("store_and_fwd_flag").isin("Y", "N")
      )),

      reason("passenger_count", optionalFlex(
        col("passenger_count"),
        col("passenger_count") >= 0
      )),

      reason("PULocationID", col("PULocationID").isin(zones: _*)),
      reason("DOLocationID", col("DOLocationID").isin(zones: _*)),

      reason("trip_distance",
        finite(col("trip_distance"), 500.0) &&
          col("trip_distance") >= 0
      ),

      reason("tpep_pickup_datetime",
        pickup.isNotNull &&
          to_date(pickup) >= date_sub(monthStart, 1) &&
          to_date(pickup) <= date_add(last_day(monthStart), 1)
      ),

      reason("tpep_dropoff_datetime",
        dropoff.isNotNull && dropoff > pickup &&
          duration <= 86400
      )
    )

    val monetaryRules = moneyColumns.map { name =>
      val c = col(name)
      val valid = finite(c, 1000.0)

      val accepted =
        if (Set("Airport_fee", "congestion_surcharge").contains(name))
          optionalFlex(c, valid)
        else valid

      reason(name, accepted)
    }

    val errors = filter(
      array((structuralRules ++ monetaryRules): _*),
      x => x.isNotNull
    )

    val signedAmount = moneyColumns
      .map(name => coalesce(col(name) < 0, lit(false)))
      .reduce(_ || _)

    val flags = filter(array(
      when(signedAmount, lit("SIGNED_AMOUNT")),
      when(col("trip_distance") === 0, lit("ZERO_DISTANCE")),
      when(col("passenger_count") === 0, lit("ZERO_PASSENGERS")),
      when(flex, lit("FLEX_FARE")),
      when(col("RatecodeID") === 99, lit("UNKNOWN_RATE")),
      when(
        col("PULocationID").isin(264, 265) ||
          col("DOLocationID").isin(264, 265),
        lit("UNKNOWN_OR_OUTSIDE_ZONE")
      ),
      when(
        col("payment_type").isin(3, 4, 5, 6),
        lit("NON_STANDARD_PAYMENT")
      ),
      when(
        col("Airport_fee") > 0 &&
          !col("PULocationID").isin(132, 138),
        lit("AIRPORT_LOCATION_MISMATCH")
      ),
      when(
        col("cbd_congestion_fee") =!= 0 &&
          to_date(pickup) < lit("2025-01-05").cast("date"),
        lit("CBD_BEFORE_START")
      )
    ), x => x.isNotNull)

    df.withColumn("_errors", errors)
      .withColumn("_flags", flags)
      .withColumn("duration_seconds", duration)
      .withColumn(
        "is_ml_eligible",
        coalesce(
          size(col("_errors")) === 0 &&
            col("payment_type").isin(0, 1, 2) &&
            col("total_amount") > 0 &&
            col("trip_distance") > 0,
          lit(false)
        )
      )
  }
}

object QualityPipeline {

  def loadZoneIds(spark: SparkSession): Set[Int] = {
    val rows = spark.read
      .option("header", "true")
      .csv("../data/external/taxi_zone_lookup.csv")
      .select(col("LocationID").cast("int"))
      .collect()

    require(rows.forall(r => !r.isNullAt(0)),
      "Identifiant de zone manquant")

    val ids = rows.map(_.getInt(0))

    require(ids.nonEmpty && ids.forall(_ > 0) &&
      ids.distinct.length == ids.length,
      "Referentiel de zones invalide")

    ids.toSet
  }

  def clean(
    spark: SparkSession,
    input: DataFrame,
    bucket: String,
    months: Vector[String]
  ): Unit = {

    val zoneIds = loadZoneIds(spark)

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
          .otherwise(0L)).alias("ml_eligible")
      ).collect()

      input.unpersist()

      println("\n=== MOTIFS DE REJET ===")

      checked.select(explode(col("_errors")).alias("reason"))
        .groupBy("reason").count()
        .orderBy(desc("count"))
        .show(50, false)

      println("\n=== BRANCHE 1 : PARQUET VERS RUSTFS ===")

      months.foreach { month =>
        val summary = stats.find(
          _.getAs[String]("_source_month") == month
        ).get

        val total = summary.getAs[Long]("total")
        val validCount = summary.getAs[Long]("valid")
        val rejectedCount = summary.getAs[Long]("rejected")
        val mlCount = summary.getAs[Long]("ml_eligible")

        require(total == validCount + rejectedCount)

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

        println(
          s"$month : total=$total, valides=$validCount, " +
          s"rejets=$rejectedCount, ML=$mlCount"
        )
      }

    } finally {
      checked.unpersist()
    }
  }
}
