package fr.cytech.integration

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.logging.log4j.LogManager

object WarehousePipeline {
  private val log = LogManager.getLogger(getClass)

  import java.sql.{Connection, DriverManager}
  import java.util.UUID
  import scala.util.{Failure, Success, Try, Using}
  import scala.util.control.NonFatal

  def transform(valid: DataFrame): DataFrame = {
    val pickup = col("tpep_pickup_datetime")
    val dropoff = col("tpep_dropoff_datetime")

    val dimensions = Vector(
      concat(col("_source_month"), lit("-01")).alias("source_month"),
      pickup.cast("string").alias("pickup_datetime"),
      dropoff.cast("string").alias("dropoff_datetime"),
      to_date(pickup).cast("string").alias("pickup_date"),
      to_date(dropoff).cast("string").alias("dropoff_date"),
      hour(pickup).cast("short").alias("pickup_hour"),
      hour(dropoff).cast("short").alias("dropoff_hour"),
      col("VendorID").cast("short").alias("vendor_id"),
      col("RatecodeID").cast("short").alias("rate_code_id"),
      col("payment_type").cast("short").alias("payment_type_id"),
      col("PULocationID").alias("pu_location_id"),
      col("DOLocationID").alias("do_location_id"),
      col("store_and_fwd_flag"),
      col("passenger_count"),
      col("trip_distance"),
      col("duration_seconds")
    )

    val amounts = TaxiQuality.moneyColumns.map { name =>
      val target = if (name == "Airport_fee") "airport_fee" else name
      col(name).cast("decimal(12,2)").alias(target)
    }

    val metadata = Vector(
      col(TripIdentity.columnName),
      to_json(col("_flags")).alias("quality_flags"),
      col("is_ml_eligible")
    )

    valid.select((dimensions ++ amounts ++ metadata): _*)
  }

  private def execute(conn: Connection, sql: String): Unit =
    Using.resource(conn.createStatement()) { statement =>
      statement.execute(sql)
    }

  private def counts(
    conn: Connection,
    table: String,
    where: String = ""
  ): Map[String, Long] = {

    Using.resource(conn.createStatement()) { statement =>
      Using.resource(statement.executeQuery(
        s"SELECT source_month::text, COUNT(*) FROM $table " +
        s"$where GROUP BY source_month"
      )) { rs =>
        val result = Map.newBuilder[String, Long]

        while (rs.next()) {
          result += rs.getString(1) -> rs.getLong(2)
        }

        result.result()
      }
    }
  }

  private def verifyCounts(
    actual: Map[String, Long],
    expected: Map[String, Long]
  ): Unit = {
    require(
      actual.keySet.subsetOf(expected.keySet) &&
        expected.forall { case (month, n) =>
          actual.getOrElse(month, 0L) == n
        },
      s"Comptages incoherents : attendu=$expected, obtenu=$actual"
    )
  }

  private[integration] def inTransaction[A](conn: Connection)(
      operation: => A
  ): A = {
    require(conn.getAutoCommit, "Transaction deja ouverte")
    conn.setAutoCommit(false)

    Try {
      val result = operation
      conn.commit()
      result
    } match {
      case Success(result) =>
        conn.setAutoCommit(true)
        result
      case Failure(error) =>
        // Ne pas activer autoCommit si le rollback a echoue :
        // la fermeture de la connexion sera alors la seule solution sure.
        Try(conn.rollback()) match {
          case Success(_) =>
            Try(conn.setAutoCommit(true)).failed.foreach(error.addSuppressed)
          case Failure(rollbackError) =>
            error.addSuppressed(rollbackError)
        }
        throw error
    }
  }

  def load(
      valid: DataFrame,
      expected: Map[String, Long],
      audit: Option[EtlRun] = None
  ): Unit = {
    require(expected.nonEmpty, "Aucun mois a integrer")

    val host = SparkRuntime.required("POSTGRES_HOST")
    val port = SparkRuntime.required("POSTGRES_PORT")
    val database = SparkRuntime.required("POSTGRES_DB")
    val user = SparkRuntime.required("POSTGRES_USER")
    val password = SparkRuntime.required("POSTGRES_PASSWORD")

    val url =
      s"jdbc:postgresql://$host:$port/$database?reWriteBatchedInserts=true"

    val expectedDates = expected.map { case (month, n) =>
      java.time.YearMonth.parse(month).atDay(1).toString -> n
    }

    val dateList = expectedDates.keys.toVector.sorted
      .map(date => s"DATE '$date'").mkString(", ")

    val predicate = s"source_month IN ($dateList)"

    val stage =
      "dw.stage_" + UUID.randomUUID().toString.replace("-", "")

    val prepared = transform(valid)
    val columns = prepared.columns.toVector

    Class.forName("org.postgresql.Driver")

    Using.resource(DriverManager.getConnection(url, user, password)) { conn =>

      try {
        log.info("\n=== BRANCHE 2 : TRANSFORMATIONS OLAP ===")

        execute(conn, s"""
          CREATE UNLOGGED TABLE $stage (LIKE dw.fact_trip)
        """)

        execute(conn, s"""
          ALTER TABLE $stage
            DROP COLUMN trip_id,
            ALTER COLUMN source_month TYPE TEXT,
            ALTER COLUMN pickup_datetime TYPE TEXT,
            ALTER COLUMN dropoff_datetime TYPE TEXT,
            ALTER COLUMN pickup_date TYPE TEXT,
            ALTER COLUMN dropoff_date TYPE TEXT,
            ALTER COLUMN quality_flags TYPE TEXT
        """)

        log.info("Chargement de la table de transit")

        prepared.coalesce(3).write
          .format("jdbc")
          .option("url", url)
          .option("dbtable", stage)
          .option("user", user)
          .option("password", password)
          .option("driver", "org.postgresql.Driver")
          .option("batchsize", "2000")
          .option("numPartitions", "3")
          .option("isolationLevel", "READ_COMMITTED")
          .mode("append")
          .save()

        val stageCounts = counts(conn, stage)

        verifyCounts(stageCounts, expectedDates)

        log.info(s"Comptages du transit valides : $stageCounts")

        val selectColumns = columns.map {
          case name @ ("source_month" | "pickup_date" | "dropoff_date") =>
            s"$name::DATE"

          case name @ ("pickup_datetime" | "dropoff_datetime") =>
            s"$name::TIMESTAMP"

          case "quality_flags" =>
            "quality_flags::JSONB"

          case name => name
        }.mkString(", ")

        val inserted = inTransaction(conn) {
          execute(conn,
            "LOCK TABLE dw.fact_trip IN SHARE ROW EXCLUSIVE MODE")

          execute(conn,
            s"DELETE FROM dw.fact_trip WHERE $predicate")

          val inserted = Using.resource(conn.createStatement()) { statement =>
            statement.executeLargeUpdate(s"""
              INSERT INTO dw.fact_trip (${columns.mkString(", ")})
              SELECT $selectColumns
              FROM $stage
            """)
          }

          require(
            inserted == expectedDates.values.sum,
            s"Nombre de lignes inserees incorrect : $inserted"
          )

          verifyCounts(
            counts(conn, "dw.fact_trip", s"WHERE $predicate"),
            expectedDates
          )
          audit.foreach(_.recordWarehouse(conn))
          inserted
        }
        log.info(s"Data Warehouse : $inserted trajets integres")

        try execute(conn, "ANALYZE dw.fact_trip")
        catch {
          case NonFatal(error) => log.warn("ANALYZE apres publication a relancer", error)
        }

      } finally {
        try {
          execute(conn, s"DROP TABLE IF EXISTS $stage")
        } catch {
          case NonFatal(e) =>
            log.warn(s"Table de transit non supprimee : $stage", e)
        }
      }
    }
  }
}
