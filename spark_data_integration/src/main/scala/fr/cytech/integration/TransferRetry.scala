package fr.cytech.integration

import java.io.IOException
import java.net.URI
import java.nio.file.FileSystemException
import javax.net.ssl.SSLHandshakeException
import org.slf4j.LoggerFactory
import scala.util.control.NonFatal
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.s3.model.S3Exception

final class HttpStatusException(val status: Int, uri: URI)
    extends RuntimeException(s"Erreur HTTP $status : $uri")

object TransferRetry {
  private val log = LoggerFactory.getLogger(getClass)

  private def transientStatus(code: Int): Boolean =
    code == 408 || code == 429 || (code >= 500 && code <= 599)

  private def causedByIo(error: Throwable): Boolean = error match {
    case null => false
    case _: FileSystemException => false
    case _: SSLHandshakeException => false
    case _: IOException => true
    case other if other.getCause != other => causedByIo(other.getCause)
    case _ => false
  }

  def isTransient(error: Throwable): Boolean = error match {
    case e: HttpStatusException => transientStatus(e.status)
    case e: S3Exception => transientStatus(e.statusCode())
    case e: SdkClientException => causedByIo(e)
    case e: IOException => causedByIo(e)
    case _ => false
  }

  // Trois tentatives au total ; attente de 1 puis 2 secondes.
  // L'operation par nom ouvre ses ressources a chaque appel.
  def run[A](
      attempts: Int = 3,
      pause: Int => Unit = n => Thread.sleep(n.toLong * 1000L)
  )(operation: => A): A = {
    require(attempts > 0, "Nombre de tentatives invalide")

    def loop(attempt: Int): A = {
      try operation
      catch {
        case NonFatal(error) if attempt < attempts && isTransient(error) =>
          log.warn(
            s"Tentative $attempt/$attempts echouee " +
              s"(${error.getClass.getSimpleName}), nouvelle tentative"
          )
          pause(attempt)
          loop(attempt + 1)
      }
    }

    loop(1)
  }
}
