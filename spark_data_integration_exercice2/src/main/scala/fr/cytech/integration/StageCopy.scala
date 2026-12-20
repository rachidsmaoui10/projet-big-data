package fr.cytech.integration

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.sql.DriverManager
import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, Row}
import org.postgresql.PGConnection
import scala.util.{Try, Using}
import scala.util.control.NonFatal

// COPY par partition, sans fichier local ni collecte au driver.
// La revendication de partition et le COPY sont dans la meme transaction.
object StageCopy {
  private val bufferSize = 256 * 1024

  private[integration] def csvRow(row: Row): String =
    row.toSeq.iterator.map {
      case null => ""
      case value => "\"" + value.toString.replace("\"", "\"\"") + "\""
    }.mkString(",") + "\n"

  private[integration] def copyPartition(
      rows: Iterator[Row],
      partitionId: Int,
      url: String,
      user: String,
      password: String,
      stage: String,
      claims: String,
      columns: Vector[String]
  ): Unit = {
    require(stage.matches("dw\\.stage_[a-z0-9_]+") &&
      claims == stage + "_parts", "Tables de transit invalides")
    require(columns.nonEmpty && columns.forall(_.matches("[a-z_][a-z0-9_]*")),
      "Colonnes COPY invalides")
    Class.forName("org.postgresql.Driver")
    Using.resource(DriverManager.getConnection(url, user, password)) { conn =>
      WarehousePipeline.inTransaction(conn) {
        val claimed = Using.resource(conn.prepareStatement(
          s"INSERT INTO $claims(partition_id) VALUES (?) ON CONFLICT DO NOTHING"
        )) { stmt =>
          stmt.setInt(1, partitionId)
          stmt.executeUpdate() == 1
        }
        // Un retry ou une tentative speculative trouve le claim deja commite.
        // Si le premier COPY a echoue, son claim est annule avec ses lignes.
        if (claimed) {
          val command = s"COPY $stage (${columns.mkString(",")}) " +
            "FROM STDIN WITH (FORMAT CSV, NULL '', ENCODING 'UTF8')"
          val copy = conn.unwrap(classOf[PGConnection]).getCopyAPI.copyIn(command)
          val buffer = new ByteArrayOutputStream(bufferSize)
          def flush(): Unit = {
            if (buffer.size() > 0) {
              val bytes = buffer.toByteArray
              copy.writeToCopy(bytes, 0, bytes.length)
              buffer.reset()
            }
          }
          try {
            val written = rows.foldLeft(0L) { (count, row) =>
              val bytes = csvRow(row).getBytes(StandardCharsets.UTF_8)
              buffer.write(bytes, 0, bytes.length)
              if (buffer.size() >= bufferSize) flush()
              count + 1L
            }
            flush()
            val received = copy.endCopy()
            require(received == written,
              s"Partition $partitionId : COPY $received / $written")
          } catch {
            case NonFatal(error) =>
              if (copy.isActive) {
                Try(copy.cancelCopy()).failed.foreach(error.addSuppressed)
              }
              throw error
          }
        }
      }
    }
  }

  def write(
      prepared: DataFrame,
      url: String,
      user: String,
      password: String,
      stage: String,
      claims: String
  ): Unit = {
    val columns = prepared.columns.toVector
    prepared.coalesce(3).foreachPartition { rows: Iterator[Row] =>
      StageCopy.copyPartition(rows, TaskContext.getPartitionId(),
        url, user, password, stage, claims, columns)
    }
  }
}
