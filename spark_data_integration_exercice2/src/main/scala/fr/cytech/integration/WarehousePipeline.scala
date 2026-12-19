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

  private def writerFor(value: String): String = {
    require(Set("jdbc", "copy").contains(value),
      "NYC_WAREHOUSE_STAGE_WRITER doit etre jdbc ou copy")
    value
  }

  private def withStage[A](
      conn: Connection,
      prepared: DataFrame,
      expectedDates: Map[String, Long],
      url: String,
      user: String,
      password: String,
      writer: String
  )(operation: (String, Long) => A): A = {
    writerFor(writer)
    val stage =
      "dw.stage_" + UUID.randomUUID().toString.replace("-", "")
    val claims = stage + "_parts"
    try {
      execute(conn, s"CREATE UNLOGGED TABLE $stage (LIKE dw.fact_trip)")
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
      if (writer == "copy") {
        execute(conn, s"CREATE UNLOGGED TABLE $claims (partition_id INTEGER PRIMARY KEY)")
      }

      log.info(s"Chargement de la table de transit : $writer")
      val started = System.nanoTime()
      writer match {
        case "jdbc" =>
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
        case "copy" => StageCopy.write(prepared, url, user, password, stage, claims)
      }
      val elapsedMs = (System.nanoTime() - started) / 1000000L

      val stageCounts = counts(conn, stage)
      verifyCounts(stageCounts, expectedDates)
      log.info(s"Comptages du transit valides : $stageCounts")
      log.info(s"Transit : writer=$writer, rows=${stageCounts.values.sum}, ms=$elapsedMs")
      operation(stage, elapsedMs)
    } finally {
      try {
        execute(conn, s"DROP TABLE IF EXISTS $stage, $claims")
      } catch {
        case NonFatal(e) => log.warn(s"Transit non supprime : $stage", e)
      }
    }
  }

  // Benchmark sans modification des faits, de l'audit ni du lac.
  // Les stages sont independants et supprimes apres chaque mesure.
  def benchmarkStage(valid: DataFrame, month: String, expected: Long): Unit = {
    require(expected > 0, "Aucun trajet a comparer")
    val host = SparkRuntime.required("POSTGRES_HOST")
    val port = SparkRuntime.required("POSTGRES_PORT")
    val database = SparkRuntime.required("POSTGRES_DB")
    val user = SparkRuntime.required("POSTGRES_USER")
    val password = SparkRuntime.required("POSTGRES_PASSWORD")
    val url =
      s"jdbc:postgresql://$host:$port/$database?reWriteBatchedInserts=true"
    val date = java.time.YearMonth.parse(month).atDay(1).toString
    val prepared = transform(valid)
      .persist(org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK)
    Class.forName("org.postgresql.Driver")
    try {
      require(prepared.count() == expected, "Source du benchmark modifiee")
      Using.resource(DriverManager.getConnection(url, user, password)) { conn =>
        // ABBA : limiter le biais de cache et d'ordre de passage.
        val results = Vector("jdbc", "copy", "copy", "jdbc").map { writer =>
          withStage(conn, prepared, Map(date -> expected), url, user, password,
            writer) { (stage, elapsedMs) =>
            val signature = Using.resource(conn.createStatement()) { stmt =>
              Using.resource(stmt.executeQuery(
                s"""SELECT count(*), sum(total_amount), sum(duration_seconds),
                   |count(rate_code_id), count(passenger_count),
                   |count(*) FILTER (WHERE is_ml_eligible),
                   |sum(hashtextextended(row_to_json(t)::text, 0)::numeric),
                   |count(*) FILTER (WHERE trip_key ~ '^[0-9a-f]{64}$$')
                   |FROM $stage t""".stripMargin
              )) { rs =>
                require(rs.next(), "Signature de transit absente")
                (1 to 8).map(i => rs.getString(i)).toVector
              }
            }
            require(signature.last == expected.toString, "Empreintes invalides")
            (writer, elapsedMs, signature)
          }
        }
        require(results.map(_._3).distinct.size == 1,
          "Signatures des stages differentes")
        log.info(s"Signature de controle commune : ${results.head._3.mkString(", ")}")
        results.groupBy(_._1).toVector.sortBy(_._1).foreach { case (writer, runs) =>
          val times = runs.map(_._2)
          log.info(s"BENCHMARK_STAGE writer=$writer rows=$expected " +
            s"ms=${times.mkString(",")} mean_ms=${times.sum.toDouble / times.size}")
        }
      }
    } finally prepared.unpersist()
  }

  // Les noms et les bornes sont derives de dates validees par YearMonth.
  // Une table homonyme non attachee (ou mal bornee) ne doit jamais etre videe.
  private def ensurePartition(conn: Connection, date: String): String = {
    val start = java.time.LocalDate.parse(date)
    require(start.getDayOfMonth == 1, "Debut de partition invalide")
    val end = start.plusMonths(1)
    val name = f"fact_trip_y${start.getYear}%04dm${start.getMonthValue}%02d"
    val table = s"dw.$name"

    val exists = Using.resource(conn.prepareStatement(
      "SELECT to_regclass(?) IS NOT NULL"
    )) { stmt =>
      stmt.setString(1, table)
      Using.resource(stmt.executeQuery()) { rs =>
        rs.next() && rs.getBoolean(1)
      }
    }
    if (!exists) {
      execute(conn, s"""
        CREATE TABLE $table PARTITION OF dw.fact_trip
        FOR VALUES FROM ('$start') TO ('$end')
      """)
    }

    val expectedBound = s"FOR VALUES FROM ('$start') TO ('$end')"
    Using.resource(conn.prepareStatement("""
      SELECT pg_get_expr(c.relpartbound, c.oid)
      FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
      WHERE c.oid = to_regclass(?) AND c.relkind = 'r'
        AND i.inhparent = 'dw.fact_trip'::regclass
    """)) { stmt =>
      stmt.setString(1, table)
      Using.resource(stmt.executeQuery()) { rs =>
        require(rs.next() && rs.getString(1) == expectedBound,
          s"Partition incorrecte : $table")
      }
    }
    table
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

    val prepared = transform(valid)
    val columns = prepared.columns.toVector
    val writer = writerFor(sys.env.getOrElse("NYC_WAREHOUSE_STAGE_WRITER", "copy"))
    Class.forName("org.postgresql.Driver")

    Using.resource(DriverManager.getConnection(url, user, password)) { conn =>
      log.info("\n=== BRANCHE 2 : TRANSFORMATIONS OLAP ===")
      withStage(conn, prepared, expectedDates, url, user, password, writer) {
          (stage, _) =>
        val selectColumns = columns.map {
          case name @ ("source_month" | "pickup_date" | "dropoff_date") =>
            s"$name::DATE"

          case name @ ("pickup_datetime" | "dropoff_datetime") =>
            s"$name::TIMESTAMP"

          case "quality_flags" =>
            "quality_flags::JSONB"

          case name => name
        }.mkString(", ")

        val publicationStarted = System.nanoTime()
        val inserted = inTransaction(conn) {
          // Serialiser les publications, mais ne verrouiller exclusivement
          // que les partitions touchees pendant le TRUNCATE.
          execute(conn, "SET LOCAL datestyle = 'ISO, YMD'")
          execute(conn,
            "LOCK TABLE ONLY dw.fact_trip IN SHARE ROW EXCLUSIVE MODE")
          val partitions = expectedDates.keys.toVector.sorted.map(
            date => ensurePartition(conn, date)
          )
          log.info(s"Remplacement des partitions : ${partitions.mkString(", ")}")
          // Transactionnel, sans CASCADE ni RESTART IDENTITY.
          execute(conn, s"TRUNCATE TABLE ${partitions.mkString(", ")}")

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
          // Les faits, les agregats BI et l'audit sont publies ensemble.
          val aggregateStarted = System.nanoTime()
          expectedDates.toVector.sortBy(_._1).foreach { case (date, n) =>
            Using.resource(conn.prepareStatement(
              "SELECT dw.refresh_dashboard_aggregates(?::date)"
            )) { stmt =>
              stmt.setString(1, date)
              Using.resource(stmt.executeQuery()) { rs =>
                require(rs.next() && rs.getLong(1) == n,
                  s"Comptage des agregats incorrect : $date")
              }
            }
          }
          val aggregateMs = (System.nanoTime() - aggregateStarted) / 1000000L
          log.info(s"Agregats dashboard actualises : ms=$aggregateMs")
          audit.foreach(_.recordWarehouse(conn))
          inserted
        }
        val publicationMs = (System.nanoTime() - publicationStarted) / 1000000L
        log.info(s"Data Warehouse : $inserted trajets integres, publication_ms=$publicationMs")

        try {
          execute(conn, "ANALYZE dw.fact_trip")
          execute(conn, "ANALYZE dw.agg_trip_daily")
          execute(conn, "ANALYZE dw.agg_trip_breakdown")
        }
        catch {
          case NonFatal(error) => log.warn("ANALYZE apres publication a relancer", error)
        }

      }
    }
  }
}
