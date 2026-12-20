package fr.cytech.integration

import java.time.YearMonth
import java.util.Locale
import org.apache.logging.log4j.LogManager
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object TaxiSchema {
  private val log = LogManager.getLogger(getClass)
  val cbdColumn = "cbd_congestion_fee"
  private val firstCbdMonth = YearMonth.of(2025, 1)

  val columns: Vector[String] = Vector(
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type"
  ) ++ TaxiQuality.moneyColumns

  private def key(name: String): String = name.toLowerCase(Locale.ROOT)

  private def numeric(t: DataType): Boolean = t match {
    case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
    case _: DecimalType => true
    case _ => false
  }

  private def quoted(name: String): String =
    "`" + name.replace("`", "``") + "`"

  // Seules les differences de schema dont la semantique est connue sont
  // normalisees. Une conversion numerique invalide bloque le fichier,
  // au lieu de fabriquer une valeur ou de masquer un null hors contrat.
  def normalize(raw: DataFrame, month: String): DataFrame = {
    val historical = YearMonth.parse(month).isBefore(firstCbdMonth)
    val grouped = raw.schema.fields.toVector.groupBy(f => key(f.name))

    require(grouped.values.forall(_.size == 1),
      "Colonnes ambigues : doublons apres normalisation de la casse")

    val actual = grouped.map { case (name, fields) => name -> fields.head }
    val missing = columns.filterNot(name => actual.contains(key(name)))
    val invalidMissing = missing.filterNot(name => historical && name == cbdColumn)
    require(invalidMissing.isEmpty,
      s"Colonnes obligatoires absentes pour $month : ${invalidMissing.mkString(", ")}")

    val extra = actual.keySet.diff(columns.map(key).toSet)
    if (extra.nonEmpty)
      log.warn(s"Colonnes hors contrat ignorees pour $month : ${extra.toVector.sorted.mkString(", ")}")
    if (missing.contains(cbdColumn))
      log.info(s"$month : $cbdColumn non applicable, valeur NULL ajoutee")

    val conversions: Vector[(String, Column, Option[Column])] = columns.map { name =>
      val target = TaxiQuality.expectedSchema(name)
      actual.get(key(name)) match {
        case None => (name, lit(null).cast(target).alias(name), None)
        case Some(field) =>
          val source = col(quoted(field.name))

          if (field.dataType == target) {
            (name, source.alias(name), None)
          } else {
            // Les timestamps TLC sont des heures civiles locales.
            // Pas de conversion implicite TimestampType vers TimestampNTZType.
            require(numeric(field.dataType) && numeric(target),
              s"Type incompatible pour $name : ${field.dataType} -> $target")

            val converted = expr(s"try_cast(${quoted(field.name)} AS ${target.sql})")

            val invalid = target match {
              case IntegerType | LongType =>
                source.isNotNull && (converted.isNull ||
                  !source.eqNullSafe(converted.cast(field.dataType)))
              case _ => source.isNotNull && converted.isNull
            }

            log.info(s"$month : $name, conversion ${field.dataType} -> $target")
            (name, converted.alias(name), Some(invalid))
          }
      }
    }

    val checks = conversions.flatMap { case (name, _, condition) =>
      condition.map(c => count(when(c, lit(1))).alias(name))
    }
    if (checks.nonEmpty) {
      val counts = raw.agg(checks.head, checks.tail: _*).first()
      val invalid = counts.schema.fieldNames.filter(n => counts.getAs[Long](n) > 0L)
      require(invalid.isEmpty,
        s"Conversions non fiables pour $month : ${invalid.mkString(", ")}")
    }

    val normalized = raw.select(conversions.map(_._2): _*)
    TaxiQuality.checkSchema(normalized, withSource = false)
    normalized
  }
}
