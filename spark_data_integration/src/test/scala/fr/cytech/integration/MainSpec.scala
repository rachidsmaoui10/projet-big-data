package fr.cytech.integration

import org.scalatest.funsuite.AnyFunSuite
import java.io.{ByteArrayInputStream, IOException}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

class MainSpec extends AnyFunSuite {

  test("Construction du nom du fichier et de la cle S3") {
    val period = TaxiMonth.parse("2025-01")

    assert(period.fileName == "yellow_tripdata_2025-01.parquet")
    assert(period.objectKey == "nyc_raw/yellow_tripdata_2025-01.parquet")
    assert(period.source.toString.endsWith(period.fileName))
  }

  test("Rejet des mois invalides") {
    assertThrows[IllegalArgumentException] {
      TaxiMonth.parse("2025-13")
    }

    assertThrows[IllegalArgumentException] {
      TaxiMonth.parse("invalid")
    }
  }

  test("Sauvegarde locale avec controle de taille et de signature") {
    val directory = Files.createTempDirectory("taxi-test")
    val target = directory.resolve("test.parquet")
    val bytes = "PAR1testPAR1".getBytes(StandardCharsets.US_ASCII)

    try {
      ParquetFiles.saveLocal(
        new ByteArrayInputStream(bytes), bytes.length.toLong, target
      )

      assert(ParquetFiles.hasMagic(target))
      assert(Files.readAllBytes(target).sameElements(bytes))
    } finally {
      Files.deleteIfExists(target)
      Files.deleteIfExists(directory)
    }
  }

  test("Rejet d'un fichier incomplet") {
    val directory = Files.createTempDirectory("taxi-test-invalid")
    val target = directory.resolve("invalid.parquet")
    val bytes = "PAR1testPAR1".getBytes(StandardCharsets.US_ASCII)

    try {
      assertThrows[IOException] {
        ParquetFiles.saveLocal(
          new ByteArrayInputStream(bytes), 100L, target
        )
      }

      assert(!Files.exists(target))
    } finally {
      Files.deleteIfExists(target)
      Files.deleteIfExists(directory)
    }
  }

  test("Calcul SHA-256 correct") {
    val bytes = "abc".getBytes(StandardCharsets.US_ASCII)

    val hash = RustFsStorage.sha256(
      new ByteArrayInputStream(bytes)
    )

    assert(hash ==
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
  }

  test("La collecte locale ne remplace pas un fichier existant") {
    val directory = Files.createTempDirectory("taxi-test-existing")
    val target = directory.resolve("existing.parquet")
    val bytes = "PAR1testPAR1".getBytes(StandardCharsets.US_ASCII)

    try {
      Files.write(target, bytes)

      assertThrows[IllegalArgumentException] {
        ParquetFiles.saveLocal(
          new ByteArrayInputStream(bytes), bytes.length.toLong, target
        )
      }

      assert(Files.readAllBytes(target).sameElements(bytes))
    } finally {
      Files.deleteIfExists(target)
      Files.deleteIfExists(directory)
    }
  }
}
