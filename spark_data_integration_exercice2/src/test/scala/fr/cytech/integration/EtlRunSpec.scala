package fr.cytech.integration

import org.scalatest.funsuite.AnyFunSuite

class EtlRunSpec extends AnyFunSuite {
  test("Les ecritures clean et run sont journalisees") {
    assert(EtlRun.modeFor(JobMode.Clean).contains("clean"))
    assert(EtlRun.modeFor(JobMode.Run).contains("run"))
  }

  test("Les diagnostics restent sans ecriture PostgreSQL") {
    assert(EtlRun.modeFor(JobMode.Check).isEmpty)
    assert(EtlRun.modeFor(JobMode.Audit).isEmpty)
    assert(EtlRun.modeFor(JobMode.Profile).isEmpty)
  }

  test("Comptages ETL coherents, y compris zero ligne valide") {
    assert(EtlCounts(10, 8, 2, 6).ml == 6L)
    assert(EtlCounts(10, 0, 10, 0).valid == 0L)
    assert(EtlCounts(0, 0, 0, 0).total == 0L)
  }

  test("Comptages negatifs ou incoherents refuses") {
    intercept[IllegalArgumentException] { EtlCounts(-1, 0, 0, 0) }
    intercept[IllegalArgumentException] { EtlCounts(10, 8, 1, 6) }
    intercept[IllegalArgumentException] { EtlCounts(10, 8, 2, 9) }
  }
}
