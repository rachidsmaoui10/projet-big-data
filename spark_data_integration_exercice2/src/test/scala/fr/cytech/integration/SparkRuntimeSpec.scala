package fr.cytech.integration

import org.apache.spark.SparkConf
import org.scalatest.funsuite.AnyFunSuite

class SparkRuntimeSpec extends AnyFunSuite {

  test("Le master explicite prime sur le master de developpement") {
    val conf = new SparkConf(false).setMaster("spark://cluster:7077")
    val configured = SparkRuntime.configure(conf, Some("local[3]"))

    assert(configured.get("spark.master") == "spark://cluster:7077")
    assert(!configured.contains("spark.driver.host"))
    assert(!configured.contains("spark.driver.bindAddress"))
    assert(!configured.contains("spark.sql.shuffle.partitions"))
  }

  test("Le master local par defaut est utilisable avec sbt run") {
    val configured = SparkRuntime.configure(new SparkConf(false), None)

    assert(configured.get("spark.master") == "local[3]")
    assert(configured.get("spark.ui.enabled") == "true")
    assert(configured.get("spark.sql.shuffle.partitions") == "12")
  }

  test("Le fuseau de calcul civil UTC est impose, sans decalage des dates TLC") {
    val conf = new SparkConf(false)
      .set("spark.sql.session.timeZone", "America/New_York")
    val configured = SparkRuntime.configure(conf, None)
    assert(configured.get("spark.sql.session.timeZone") == "UTC")
  }

  test("SPARK_MASTER peut fournir le master en mode developpement") {
    val configured = SparkRuntime.configure(new SparkConf(false), Some("local[2]"))

    assert(configured.get("spark.master") == "local[2]")
  }

  test("La configuration explicite de la UI et des partitions est conservee") {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .set("spark.ui.enabled", "false")
      .set("spark.sql.shuffle.partitions", "5")
      .setAppName("Test externe")

    val configured = SparkRuntime.configure(conf, Some("local[3]"))

    assert(configured.get("spark.master") == "local[1]")
    assert(configured.get("spark.ui.enabled") == "false")
    assert(configured.get("spark.sql.shuffle.partitions") == "5")
    assert(configured.get("spark.app.name") == "Test externe")
  }
}
