ThisBuild / scalaVersion := "2.13.18"
ThisBuild / organization := "fr.cytech"
ThisBuild / version := "1.0.0"

name := "spark_data_integration_exercice2"

val sparkVersion = "4.2.0"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-hadoop-cloud" % sparkVersion % "provided",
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

Compile / run / mainClass := Some("fr.cytech.integration.Main")
Compile / run / fork := true
Compile / run / javaOptions ++= runtimeOptions

Test / fork := true
Test / javaOptions ++= runtimeOptions
Test / parallelExecution := false
libraryDependencies += "org.postgresql" % "postgresql" % "42.7.15"

// Le cluster fournit Spark, Hadoop et Scala. Le JAR contient le code et JDBC.
assembly / mainClass := Some("fr.cytech.integration.Main")
assembly / assemblyJarName := "nyc-taxi-integration.jar"
assembly / assemblyOption := (assembly / assemblyOption).value.withIncludeScala(false)

// Pour le developpement local seulement, sbt run retrouve les dependances
// provided. Cette surcharge est limitee a run, pas a l'assembly.
Compile / run / fullClasspath := (Compile / fullClasspath).value
