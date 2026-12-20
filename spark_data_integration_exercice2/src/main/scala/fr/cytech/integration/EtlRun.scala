package fr.cytech.integration

import java.sql.{Connection, Date, DriverManager}
import java.time.YearMonth
import java.util.UUID
import org.apache.logging.log4j.LogManager
import scala.util.{Try, Using}
import scala.util.control.NonFatal

final case class EtlCounts(total: Long, valid: Long, rejected: Long, ml: Long) {
  require(total >= 0L && valid >= 0L && rejected >= 0L && ml >= 0L,
    "Comptages ETL negatifs")
  require(valid <= total && rejected == total - valid && ml <= valid,
    "Comptages ETL incoherents")
}

// Journal de controle pilote depuis le driver, jamais depuis les executeurs.
final class EtlRun private (
    val id: UUID,
    val mode: String,
    val months: Vector[String]
) {
  import EtlRun._

  def recordQuality(month: String, counts: EtlCounts): Unit = {
    require(months.contains(month), "Mois absent du run")
    transaction { conn =>
      Using.resource(conn.prepareStatement("""
        UPDATE dw.etl_run
        SET total = ?, valides = ?, rejets = ?, eligibles_ml = ?,
            quality_completed_at = clock_timestamp()
        WHERE run_id = ? AND source_month = ? AND status = 'RUNNING'
          AND quality_completed_at IS NULL
      """)) { stmt =>
        stmt.setLong(1, counts.total)
        stmt.setLong(2, counts.valid)
        stmt.setLong(3, counts.rejected)
        stmt.setLong(4, counts.ml)
        stmt.setObject(5, id)
        stmt.setDate(6, monthDate(month))
        require(stmt.executeUpdate() == 1, "Journal qualite non mis a jour")
      }
    }
  }

  def recordLake(month: String): Unit = {
    require(months.contains(month), "Mois absent du run")
    transaction { conn =>
      Using.resource(conn.prepareStatement("""
        UPDATE dw.etl_run SET lake_published_at = clock_timestamp()
        WHERE run_id = ? AND source_month = ? AND status = 'RUNNING'
          AND quality_completed_at IS NOT NULL AND lake_published_at IS NULL
      """)) { stmt =>
        stmt.setObject(1, id)
        stmt.setDate(2, monthDate(month))
        require(stmt.executeUpdate() == 1, "Journal RustFS non mis a jour")
      }
    }
  }

  // Appele DANS la transaction de publication des faits. Si le commit des
  // faits echoue, cette mise a jour est annulee en meme temps.
  private[integration] def recordWarehouse(conn: Connection): Unit = {
    require(mode == "run" && !conn.getAutoCommit,
      "Publication SQL hors transaction de run")
    Using.resource(conn.prepareStatement("""
      UPDATE dw.etl_run SET warehouse_published_at = clock_timestamp()
      WHERE run_id = ? AND status = 'RUNNING' AND mode = 'run'
        AND lake_published_at IS NOT NULL AND warehouse_published_at IS NULL
    """)) { stmt =>
      stmt.setObject(1, id)
      require(stmt.executeUpdate() == months.size,
        "Journal PostgreSQL incomplet")
    }
  }

  private def succeed(): Unit = transaction { conn =>
    Using.resource(conn.prepareStatement("""
      UPDATE dw.etl_run
      SET status = 'SUCCESS', finished_at = clock_timestamp()
      WHERE run_id = ? AND status = 'RUNNING'
        AND lake_published_at IS NOT NULL
        AND (mode = 'clean' OR warehouse_published_at IS NOT NULL)
    """)) { stmt =>
      stmt.setObject(1, id)
      require(stmt.executeUpdate() == months.size,
        "Run incomplet : statut SUCCESS refuse")
    }
  }

  private def fail(error: Throwable): Unit = transaction { conn =>
    Using.resource(conn.prepareStatement("""
      UPDATE dw.etl_run
      SET status = 'FAILED', finished_at = clock_timestamp(), error_type = ?
      WHERE run_id = ? AND status = 'RUNNING'
    """)) { stmt =>
      // Pas de message brut pouvant contenir des URLs ou des secrets.
      stmt.setString(1, error.getClass.getName)
      stmt.setObject(2, id)
      require(stmt.executeUpdate() == months.size,
        "Journal d'echec incomplet")
    }
  }
}

object EtlRun {
  private val log = LogManager.getLogger(getClass)

  def modeFor(mode: JobMode): Option[String] = mode match {
    case JobMode.Clean => Some("clean")
    case JobMode.Run => Some("run")
    case _ => None
  }

  private def monthDate(month: String): Date =
    Date.valueOf(YearMonth.parse(month).atDay(1))

  private def transaction[A](operation: Connection => A): A = {
    val host = SparkRuntime.required("POSTGRES_HOST")
    val port = SparkRuntime.required("POSTGRES_PORT")
    val database = SparkRuntime.required("POSTGRES_DB")
    val user = SparkRuntime.required("POSTGRES_USER")
    val password = SparkRuntime.required("POSTGRES_PASSWORD")
    val url = s"jdbc:postgresql://$host:$port/$database"
    Class.forName("org.postgresql.Driver")
    Using.resource(DriverManager.getConnection(url, user, password)) { conn =>
      WarehousePipeline.inTransaction(conn) { operation(conn) }
    }
  }

  def tracked[A](
      mode: String,
      months: Vector[String],
      appId: String
  )(operation: EtlRun => A): A = {
    require(Set("clean", "run").contains(mode), "Mode ETL non productif")
    require(months.nonEmpty && months.distinct == months, "Mois ETL invalides")

    val run = new EtlRun(UUID.randomUUID(), mode, months)
    transaction { conn =>
      Using.resource(conn.prepareStatement("""
        INSERT INTO dw.etl_run (run_id, source_month, mode, spark_app_id)
        VALUES (?, ?, ?, ?)
      """)) { stmt =>
        months.foreach { month =>
          stmt.setObject(1, run.id)
          stmt.setDate(2, monthDate(month))
          stmt.setString(3, mode)
          stmt.setString(4, appId)
          require(stmt.executeUpdate() == 1, "Demarrage ETL non journalise")
        }
      }
    }
    log.info(s"ETL run_id=${run.id}, mode=$mode, mois=${months.mkString(",")}")

    try {
      val result = operation(run)
      run.succeed()
      log.info(s"ETL run_id=${run.id}, statut=SUCCESS")
      result
    } catch {
      case NonFatal(error) =>
        Try(run.fail(error)).failed.foreach(error.addSuppressed)
        log.error(s"ETL run_id=${run.id}, traitement en echec : ${error.getClass.getName}")
        throw error
    }
  }
}
