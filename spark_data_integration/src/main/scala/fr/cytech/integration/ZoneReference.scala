package fr.cytech.integration

import java.io.{IOException, InputStream}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardCopyOption}
import org.apache.commons.csv.CSVFormat
import scala.jdk.CollectionConverters._
import scala.util.Using

object ZoneReference {
  val fileName = "taxi_zone_lookup.csv"
  val source: URI =
    URI.create("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv")
  val objectKey = s"nyc_reference/$fileName"

  private val expectedHeader =
    Vector("LocationID", "Borough", "Zone", "service_zone")

  def validate(path: Path): Unit = {
    val format = CSVFormat.DEFAULT.builder()
      .setHeader()
      .setSkipHeaderRecord(true)
      .get()

    Using.resource(Files.newBufferedReader(path, StandardCharsets.UTF_8)) { reader =>
      Using.resource(format.parse(reader)) { parser =>
        require(parser.getHeaderNames.asScala.toVector == expectedHeader,
          "Entete du referentiel TLC invalide")

        val records = parser.iterator().asScala.toVector
        require(records.forall(record => record.size() == expectedHeader.size),
          "Nombre de champs CSV invalide")

        val ids = records.map { record =>
          require(record.get("Borough").trim.nonEmpty &&
            record.get("Zone").trim.nonEmpty, "Zone ou district absent")
          record.get("LocationID").toIntOption.getOrElse {
            throw new IllegalArgumentException("LocationID invalide")
          }
        }

        // Les 265 identifiants du referentiel TLC utilise par le projet.
        require(ids.sorted == (1 to 265).toVector,
          "Identifiants TLC manquants, dupliques ou hors contrat (1-265)")
      }
    }
  }

  def saveLocal(input: InputStream, expectedLength: Long, target: Path): Path = {
    val destination = target.toAbsolutePath.normalize()
    require(!Files.exists(destination),
      s"Le fichier existe deja : $destination")
    Files.createDirectories(destination.getParent)
    val temporary = Files.createTempFile(destination.getParent, "zones-", ".part")

    try {
      val copied = Files.copy(input, temporary, StandardCopyOption.REPLACE_EXISTING)
      if (copied != expectedLength)
        throw new IOException("Referentiel TLC incomplet")
      validate(temporary)
      Files.move(temporary, destination)
    } finally {
      Files.deleteIfExists(temporary)
    }
  }
}
