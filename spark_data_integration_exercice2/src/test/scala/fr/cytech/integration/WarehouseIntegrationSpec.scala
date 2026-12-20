package fr.cytech.integration

import java.sql.{Connection, DriverManager, SQLException}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Using

// Lancer uniquement avec scripts/test_warehouse_integration.sh.
// Aucun accès à la base métier ni à RustFS dans cette suite.
class WarehouseIntegrationSpec extends AnyFunSuite with BeforeAndAfterAll {
  private val enabled = sys.env.get("NYC_RUN_INTEGRATION_TESTS").contains("1")
  private var spark: SparkSession = _
  private val jan = "2025-01"
  private val feb = "2025-02"

  private case class Fact(id: Long, key: String, month: String, amount: BigDecimal)
  private case class Audit(status: String, lake: Boolean, warehouse: Boolean)

  private def database: String = {
    val name = SparkRuntime.required("POSTGRES_DB")
    require(enabled && name.matches("nyc_dw_it_[0-9]+_[0-9]+"),
      "Tests destructifs interdits hors base ephemere")
    name
  }

  private def withConnection[A](operation: Connection => A): A = {
    val name = database
    val host = SparkRuntime.required("POSTGRES_HOST")
    val port = SparkRuntime.required("POSTGRES_PORT")
    val user = SparkRuntime.required("POSTGRES_USER")
    val password = SparkRuntime.required("POSTGRES_PASSWORD")
    Class.forName("org.postgresql.Driver")
    Using.resource(DriverManager.getConnection(
      s"jdbc:postgresql://$host:$port/$name", user, password
    )) { conn =>
      Using.resource(conn.createStatement()) { statement =>
        Using.resource(statement.executeQuery("SELECT current_database()")) { rs =>
          require(rs.next() && rs.getString(1) == name, "Base de test incorrecte")
        }
      }
      operation(conn)
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    if (enabled) {
      withConnection(_ => ())
      spark = SparkSession.builder()
        .appName("WarehouseIntegrationTests")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", SparkRuntime.civilTimeZone)
        .getOrCreate()
      spark.sparkContext.setLogLevel("WARN")
    }
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def reset(): Unit = withConnection { conn =>
    Using.resource(conn.createStatement()) { stmt =>
      stmt.execute(
        "TRUNCATE dw.fact_trip, dw.etl_run, " +
          "dw.agg_trip_daily, dw.agg_trip_breakdown"
      )
    }
    ()
  }

  private def valid(
      month: String,
      size: Long = 1L,
      price: Double = 20.0,
      pickupZone: Int = 1,
      pickupTime: Option[String] = None,
      dropoffTime: Option[String] = None
  ): DataFrame = {
    val columns = Vector(
      lit(1).alias("VendorID"),
      lit(pickupTime.getOrElse(s"$month-15 12:00:00")).cast("timestamp_ntz")
        .alias("tpep_pickup_datetime"),
      lit(dropoffTime.getOrElse(s"$month-15 12:15:00")).cast("timestamp_ntz")
        .alias("tpep_dropoff_datetime"),
      lit(1L).alias("passenger_count"),
      lit(4.0).alias("trip_distance"),
      lit(1L).alias("RatecodeID"),
      lit("N").alias("store_and_fwd_flag"),
      lit(pickupZone).alias("PULocationID"),
      lit(2).alias("DOLocationID"),
      lit(1L).alias("payment_type"),
      lit(month).alias("_source_month")
    )
    val money = TaxiQuality.moneyColumns.map { name =>
      lit(if (Set("fare_amount", "total_amount").contains(name)) price
        else 0.0).alias(name)
    }
    // Zone 999 est acceptee uniquement dans le referentiel synthetique
    // de ce test, afin de provoquer une vraie erreur FK dans l'entrepot.
    val checked = TaxiQuality.validate(
      spark.range(size).select((columns ++ money): _*), Set(1, 2, 999)
    )
    assert(checked.filter(org.apache.spark.sql.functions.size(col("_errors")) > 0)
      .count() == 0)
    checked.filter(org.apache.spark.sql.functions.size(col("_errors")) === 0)
  }

  private def facts: Vector[Fact] = withConnection { conn =>
    Using.resource(conn.createStatement()) { stmt =>
      Using.resource(stmt.executeQuery(
        "SELECT trip_id, trip_key, source_month::text, total_amount " +
          "FROM dw.fact_trip ORDER BY trip_id"
      )) { rs =>
        val result = Vector.newBuilder[Fact]
        while (rs.next()) {
          result += Fact(rs.getLong(1), rs.getString(2), rs.getString(3),
            BigDecimal(rs.getBigDecimal(4)))
        }
        result.result()
      }
    }
  }

  private def aggregateSnapshot: Vector[String] = withConnection { conn =>
    Vector("agg_trip_daily", "agg_trip_breakdown").flatMap { table =>
      Using.resource(conn.createStatement()) { stmt =>
        Using.resource(stmt.executeQuery(
          s"SELECT row_to_json(t)::text FROM dw.$table t"
        )) { rs =>
          val result = Vector.newBuilder[String]
          while (rs.next()) result += rs.getString(1)
          result.result().sorted
        }
      }
    }
  }

  private def audits: Vector[Audit] = withConnection { conn =>
    Using.resource(conn.createStatement()) { stmt =>
      Using.resource(stmt.executeQuery(
        "SELECT status, lake_published_at IS NOT NULL, " +
          "warehouse_published_at IS NOT NULL FROM dw.etl_run"
      )) { rs =>
        val result = Vector.newBuilder[Audit]
        while (rs.next()) {
          result += Audit(rs.getString(1), rs.getBoolean(2), rs.getBoolean(3))
        }
        result.result()
      }
    }
  }

  private def assertNoStage(): Unit = withConnection { conn =>
    Using.resource(conn.createStatement()) { stmt =>
      Using.resource(stmt.executeQuery(
        "SELECT count(*) FROM pg_tables WHERE schemaname = 'dw' " +
          "AND left(tablename, 6) = 'stage_'"
      )) { rs =>
        assert(rs.next() && rs.getLong(1) == 0L)
      }
    }
  }

  private def tracked(month: String, count: Long,
                      markLake: Boolean = true)(df: DataFrame): Unit =
    EtlRun.tracked("run", Vector(month), spark.sparkContext.applicationId) { run =>
      run.recordQuality(month, EtlCounts(count, count, 0L, count))
      // Simulation explicite de la branche lac pour isoler le test SQL.
      // Le chemin RustFS a deja sa propre verification de bout en bout.
      if (markLake) run.recordLake(month)
      WarehousePipeline.load(df, Map(month -> count), Some(run))
    }

  private def seed(): Vector[Fact] = {
    WarehousePipeline.load(valid(jan, 2L).unionByName(valid(feb)),
      Map(jan -> 2L, feb -> 1L))
    facts
  }

  if (enabled) {
    test("COPY : CSV exact, transaction annulee et retry de partition sans doublon") {
      reset()
      val stage = "dw.stage_copy_test"
      val claims = stage + "_parts"
      val host = SparkRuntime.required("POSTGRES_HOST")
      val port = SparkRuntime.required("POSTGRES_PORT")
      val url = s"jdbc:postgresql://$host:$port/$database"
      val user = SparkRuntime.required("POSTGRES_USER")
      val password = SparkRuntime.required("POSTGRES_PASSWORD")
      val columns = Vector("n", "label")
      val special = "virgule, guillemet \" et retour\nligne é"
      def write(id: Int, rows: Row*): Unit =
        StageCopy.copyPartition(rows.iterator, id, url, user, password,
          stage, claims, columns)

      withConnection { conn =>
        Using.resource(conn.createStatement()) { stmt =>
          stmt.execute(s"CREATE UNLOGGED TABLE $stage (n INTEGER, label TEXT)")
          stmt.execute(s"CREATE UNLOGGED TABLE $claims (partition_id INTEGER PRIMARY KEY)")
        }
      }
      try {
        val error = intercept[SQLException] {
          write(0, Row(100, "avant erreur"), Row("invalide", "erreur"))
        }
        assert(error.getSQLState == "22P02")
        // Meme partition : le premier essai ayant echoue, le claim est libre.
        write(0, Row(1, special), Row(2, null), Row(3, ""))
        // Simulation de retry apres commit dont l'accuse de reception est perdu.
        write(0, Row(999, "a ignorer"))
        write(1, Row(4, "autre partition"))
        withConnection { conn =>
          Using.resource(conn.createStatement()) { stmt =>
            Using.resource(stmt.executeQuery(s"SELECT n, label FROM $stage ORDER BY n")) { rs =>
              val result = Vector.newBuilder[(Int, Option[String])]
              while (rs.next()) result += ((rs.getInt(1), Option(rs.getString(2))))
              assert(result.result() == Vector(
                (1, Some(special)), (2, None), (3, Some("")),
                (4, Some("autre partition"))))
            }
            Using.resource(stmt.executeQuery(s"SELECT count(*) FROM $claims")) { rs =>
              assert(rs.next() && rs.getLong(1) == 2L)
            }
          }
        }
      } finally {
        withConnection { conn =>
          Using.resource(conn.createStatement()) { stmt =>
            stmt.execute(s"DROP TABLE IF EXISTS $stage, $claims")
          }
        }
      }
      assertNoStage()
    }

    test("Chargement reel : doublons conserves, cles stables, autre mois intact") {
      reset()
      val before = seed()
      val january = before.filter(_.month == "2025-01-01")
      val february = before.filter(_.month == "2025-02-01")
      val expectedKeys = valid(jan, 2L).select("trip_key")
        .collect().map(_.getString(0)).toVector.sorted
      assert(before.size == 3 && january.size == 2 && february.size == 1)
      assert(january.map(_.key).distinct.size == 1)
      assert(january.map(_.key).sorted == expectedKeys)
      assert(january.map(_.id).distinct.size == 2)
      tracked(jan, 2L)(valid(jan, 2L))
      val after = facts
      assert(after.size == 3)
      assert(after.filter(_.month == "2025-02-01") == february)
      assert(after.filter(_.month == "2025-01-01").map(_.key).sorted ==
        expectedKeys)
      assert(audits == Vector(Audit("SUCCESS", true, true)))
      assertNoStage()
    }

    test("Nouveau mois : creation automatique de la partition, anciennes lignes conservees") {
      reset()
      val before = seed()
      val march = "2025-03"
      WarehousePipeline.load(valid(march), Map(march -> 1L))
      val after = facts
      assert(after.filterNot(_.month == "2025-03-01") == before)
      assert(after.count(_.month == "2025-03-01") == 1)
      withConnection { conn =>
        Using.resource(conn.createStatement()) { stmt =>
          Using.resource(stmt.executeQuery(
            "SELECT count(*) FROM dw.fact_trip_y2025m03"
          )) { rs => assert(rs.next() && rs.getLong(1) == 1L) }
        }
      }
      assertNoStage()
    }

    test("Changement d heure : chargement SQL civil exact du 9 mars") {
      reset()
      val before = seed()
      val march = "2025-03"
      val dst = valid(march,
        pickupTime = Some("2025-03-09 02:30:00"),
        dropoffTime = Some("2025-03-09 03:29:37"))
      val expected = dst.select("trip_key", "duration_seconds").first()
      assert(expected.getLong(1) == 3577L)
      tracked(march, 1L)(dst)
      assert(facts.filterNot(_.month == "2025-03-01") == before)
      withConnection { conn =>
        Using.resource(conn.createStatement()) { stmt =>
          val query = """
            SELECT trip_key, duration_seconds,
              pickup_datetime = TIMESTAMP '2025-03-09 02:30:00',
              dropoff_datetime = TIMESTAMP '2025-03-09 03:29:37',
              pickup_hour, dropoff_hour
            FROM dw.fact_trip WHERE source_month = '2025-03-01'
          """
          Using.resource(stmt.executeQuery(query)) { rs =>
            assert(rs.next() && rs.getString(1) == expected.getString(0))
            assert(rs.getLong(2) == 3577L && rs.getBoolean(3) && rs.getBoolean(4))
            assert(rs.getInt(5) == 2 && rs.getInt(6) == 3 && !rs.next())
          }
        }
      }
      assert(audits == Vector(Audit("SUCCESS", true, true)))
      assertNoStage()
    }

    test("Agregats BI : mois remplace, autre mois conserve, aeroport et tarifs") {
      reset()
      seed()
      tracked(jan, 3L)(valid(jan, 3L, price = 30.0))
      withConnection { conn =>
        Using.resource(conn.createStatement()) { stmt =>
          val query = """
            SELECT source_month::text, sum(trips), sum(amount_cents)
            FROM dw.agg_trip_daily GROUP BY source_month
            ORDER BY source_month
          """
          Using.resource(stmt.executeQuery(query)) { rs =>
            assert(rs.next() && rs.getString(1) == "2025-01-01")
            assert(rs.getLong(2) == 3L && rs.getLong(3) == 9000L)
            assert(rs.next() && rs.getString(1) == "2025-02-01")
            assert(rs.getLong(2) == 1L && rs.getLong(3) == 2000L)
            assert(!rs.next())
          }
          Using.resource(stmt.executeQuery("""
            SELECT kind, sum(trips), sum(amount_cents)
            FROM dw.agg_trip_breakdown GROUP BY kind ORDER BY kind
          """)) { rs =>
            Vector("airport", "rate", "zone").foreach { kind =>
              assert(rs.next() && rs.getString(1) == kind)
              assert(rs.getLong(2) == 4L && rs.getLong(3) == 11000L)
            }
            assert(!rs.next())
          }
        }
      }
      assertNoStage()
    }

    test("Violation FK pendant INSERT : faits precedents restaures, audit FAILED") {
      reset()
      val before = seed()
      assert(before.size == 3)
      val error = intercept[SQLException] {
        tracked(jan, 1L)(valid(jan, price = 35.0, pickupZone = 999))
      }
      assert(error.getSQLState == "23503")
      assert(facts == before)
      assert(audits == Vector(Audit("FAILED", true, false)))
      assertNoStage()
    }

    test("Comptage de transit incoherent : aucune modification des faits") {
      reset()
      val before = seed()
      assert(before.size == 3)
      val error = intercept[IllegalArgumentException] {
        WarehousePipeline.load(valid(jan), Map(jan -> 2L))
      }
      assert(error.getMessage.contains("Comptages incoherents"))
      assert(facts == before)
      assertNoStage()
    }

    test("Audit non publiable : rollback meme apres insertion des nouveaux faits") {
      reset()
      val before = seed()
      val aggregatesBefore = aggregateSnapshot
      assert(aggregatesBefore.nonEmpty)
      assert(before.size == 3)
      val error = intercept[IllegalArgumentException] {
        tracked(jan, 1L, markLake = false)(valid(jan, price = 40.0))
      }
      assert(error.getMessage.contains("Journal PostgreSQL incomplet"))
      assert(facts == before)
      assert(aggregateSnapshot == aggregatesBefore)
      assert(audits == Vector(Audit("FAILED", false, false)))
      assertNoStage()
    }
  } else {
    ignore("Integration PostgreSQL : lancer scripts/test_warehouse_integration.sh") {}
  }
}
