package fr.cytech.integration

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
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
          duration >= 0 && duration <= 86400
      )
    )

    val monetaryRules = moneyColumns.map { name =>
      val c = col(name)
      val valid = finite(c, 1000.0)

      val accepted =
        if (Set("Airport_fee", "congestion_surcharge").contains(name))
          optionalFlex(c, valid)
        else if (name == TaxiSchema.cbdColumn)
          valid || (monthStart < lit("2025-01-01").cast("date") && c.isNull)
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
        monthStart < lit("2025-01-01").cast("date") &&
          col("cbd_congestion_fee").isNull,
        lit("CBD_NOT_APPLICABLE")
      ),
      when(
        col("cbd_congestion_fee") =!= 0 &&
          to_date(pickup) < lit("2025-01-05").cast("date"),
        lit("CBD_BEFORE_START")
      )
    ), x => x.isNotNull)

    df.withColumn(TripIdentity.columnName, TripIdentity.key)
      .withColumn("_errors", errors)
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
