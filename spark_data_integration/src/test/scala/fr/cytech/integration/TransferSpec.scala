package fr.cytech.integration

import java.io.{ByteArrayInputStream, IOException}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Using
import software.amazon.awssdk.services.s3.model.S3Exception

class TransferSpec extends AnyFunSuite {
  private val header = "\"LocationID\",\"Borough\",\"Zone\",\"service_zone\"\n"

  private def csv(ids: Seq[Int]): Array[Byte] =
    (header + ids.map(id => s"$id,Manhattan,\"Zone, $id\",Yellow Zone\n")
      .mkString).getBytes(UTF_8)

  private def withTarget(test: Path => Unit): Unit = {
    val directory = Files.createTempDirectory("zones-test-")
    val target = directory.resolve(ZoneReference.fileName)
    try test(target)
    finally {
      Files.deleteIfExists(target)
      Files.deleteIfExists(directory)
    }
  }

  test("Referentiel TLC complet, avec virgule dans un champ cite") {
    withTarget { target =>
      val bytes = csv(1 to 265)
      Using.resource(new ByteArrayInputStream(bytes)) { input =>
        ZoneReference.saveLocal(input, bytes.length.toLong, target)
      }
      ZoneReference.validate(target)
      assert(Files.readAllBytes(target).sameElements(bytes))
      assert(ZoneReference.objectKey == "nyc_reference/taxi_zone_lookup.csv")
    }
  }

  test("Referentiel incomplet ou duplique rejete sans fichier partiel") {
    withTarget { target =>
      val bytes = csv((1 to 264) :+ 264)
      assertThrows[IllegalArgumentException] {
        Using.resource(new ByteArrayInputStream(bytes)) { input =>
          ZoneReference.saveLocal(input, bytes.length.toLong, target)
        }
      }
      assert(!Files.exists(target))
    }
  }

  test("Entete invalide rejetee") {
    withTarget { target =>
      Files.write(target, "id,ville\n1,NYC\n".getBytes(UTF_8))
      assertThrows[IllegalArgumentException](ZoneReference.validate(target))
    }
  }

  test("Referentiel existant conserve sans ecrasement") {
    withTarget { target =>
      val bytes = csv(1 to 265)
      Files.write(target, bytes)
      assertThrows[IllegalArgumentException] {
        Using.resource(new ByteArrayInputStream(bytes)) { input =>
          ZoneReference.saveLocal(input, bytes.length.toLong, target)
        }
      }
      assert(Files.readAllBytes(target).sameElements(bytes))
    }
  }

  test("Une coupure simulee ouvre un nouveau flux et recupere tout le contenu") {
    val bytes = csv(1 to 265)
    val opened = scala.collection.mutable.ArrayBuffer.empty[ByteArrayInputStream]
    val delays = scala.collection.mutable.ArrayBuffer.empty[Int]
    val result = TransferRetry.run(3, n => { delays += n; () }) {
      Using.resource(new ByteArrayInputStream(bytes)) { input =>
        opened += input
        if (opened.size == 1) {
          input.readNBytes(10)
          throw new IOException("Coupure simulee pendant le transfert")
        }
        input.readAllBytes()
      }
    }
    assert(opened.size == 2)
    assert(opened(0) ne opened(1))
    assert(delays.toVector == Vector(1))
    assert(result.sameElements(bytes))
  }

  test("Trois tentatives au maximum sur une erreur transitoire") {
    var attempts = 0
    assertThrows[IOException] {
      TransferRetry.run(3, _ => ()) {
        attempts += 1
        throw new IOException("Reseau indisponible")
      }
    }
    assert(attempts == 3)
  }

  test("HTTP 403 et S3 403 ne sont pas retentes") {
    val uri = URI.create("https://example.invalid")
    val denied = new HttpStatusException(403, uri)
    val s3Denied = S3Exception.builder().statusCode(403).build()
    assert(!TransferRetry.isTransient(denied))
    assert(!TransferRetry.isTransient(s3Denied))
    assert(TransferRetry.isTransient(new HttpStatusException(503, uri)))
    assert(TransferRetry.isTransient(S3Exception.builder().statusCode(429).build()))
    var attempts = 0
    assertThrows[HttpStatusException] {
      TransferRetry.run(3, _ => ()) {
        attempts += 1
        throw denied
      }
    }
    assert(attempts == 1)
  }

  test("Un fichier invalide ne provoque aucune nouvelle tentative") {
    var attempts = 0
    assertThrows[IllegalArgumentException] {
      TransferRetry.run(3, _ => ()) {
        attempts += 1
        throw new IllegalArgumentException("Contrat de donnees invalide")
      }
    }
    assert(attempts == 1)
  }

  test("Un telechargement incomplet nettoie le fichier temporaire avant reprise") {
    withTarget { target =>
      val bytes = csv(1 to 265)
      var attempts = 0
      TransferRetry.run(3, _ => ()) {
        attempts += 1
        val content = if (attempts == 1) bytes.take(50) else bytes
        Using.resource(new ByteArrayInputStream(content)) { input =>
          ZoneReference.saveLocal(input, bytes.length.toLong, target)
        }
      }
      assert(attempts == 2)
      assert(Files.readAllBytes(target).sameElements(bytes))
    }
  }
}
