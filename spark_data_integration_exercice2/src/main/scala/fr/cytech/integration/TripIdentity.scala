package fr.cytech.integration

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

object TripIdentity {
  val columnName = "trip_key"
  val version = "nyc-taxi-v1"
  val keyPattern = "^[0-9a-f]{64}$"

  // Ordre, noms, types normalises, nulls explicites et precision temporelle
  // font partie du contrat v1. Le mois source distingue les fichiers.
  // Une empreinte identifie le contenu, pas une occurrence physique unique.
  def key: Column = {
    val fields = Vector(
      lit(version).alias("key_version"),
      col("_source_month").alias("source_month")
    ) ++ TaxiSchema.columns.map(name => col(name).alias(name))
    val canonical = to_json(
      struct(fields: _*),
      Map(
        "ignoreNullFields" -> "false",
        "timestampNTZFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"
      )
    )
    sha2(canonical, 256)
  }
}
