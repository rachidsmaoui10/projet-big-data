ThisBuild / scalaVersion := "2.13.18"
ThisBuild / organization := "fr.cytech"
ThisBuild / version := "1.0.0"

name := "spark_data_integration_exercice2"

val sparkVersion = "4.2.0"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion,
  "org.apache.spark" %% "spark-hadoop-cloud" % sparkVersion,
  "org.scalatest" %% "scalatest" % "3.2.19" % Test
)

val runtimeOptions = Seq(
  "-Xms512m",
  "-Xmx4g",
  "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED"
)

Compile / run / fork := true
Compile / run / javaOptions ++= runtimeOptions

Test / fork := true
Test / javaOptions ++= runtimeOptions
Test / parallelExecution := false
libraryDependencies += "org.postgresql" % "postgresql" % "42.7.15"
