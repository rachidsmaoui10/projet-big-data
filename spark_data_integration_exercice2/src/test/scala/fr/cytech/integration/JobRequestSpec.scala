package fr.cytech.integration

import org.scalatest.funsuite.AnyFunSuite

class JobRequestSpec extends AnyFunSuite {
  test("Les quatre modes existants et le controle sans ecriture sont reconnus") {
    assert(JobRequest.parse(List("profile", "2025-01")).mode == JobMode.Profile)
    assert(JobRequest.parse(List("audit", "2025-01")).mode == JobMode.Audit)
    assert(JobRequest.parse(List("check", "2025-01")).mode == JobMode.Check)
    assert(JobRequest.parse(List("clean", "2025-01")).mode == JobMode.Clean)
    assert(JobRequest.parse(List("run", "2025-01")).mode == JobMode.Run)
  }

  test("Les mois dupliques sont elimines sans modifier leur ordre") {
    val request = JobRequest.parse(List("run", "2025-02", "2025-01", "2025-02"))
    assert(request.months == Vector("2025-02", "2025-01"))
  }

  test("Les arguments incomplets ou incorrects sont rejetes") {
    Seq(Nil, List("run"), List("unknown", "2025-01"),
      List("run", "2025-13"), List("run", "2025-1")).foreach { args =>
      assertThrows[IllegalArgumentException](JobRequest.parse(args))
    }
  }

  test("Le referentiel exige tous les identifiants TLC, dans tout ordre") {
    assert(QualityPipeline.validateZoneIds((1 to 265).reverse) == (1 to 265).toSet)
  }

  test("Le referentiel refuse les identifiants manquants ou dupliques") {
    assertThrows[IllegalArgumentException] {
      QualityPipeline.validateZoneIds(1 to 264)
    }
    assertThrows[IllegalArgumentException] {
      QualityPipeline.validateZoneIds((1 to 264) :+ 264)
    }
  }
}
