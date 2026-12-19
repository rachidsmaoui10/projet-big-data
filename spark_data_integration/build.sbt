ThisBuild / scalaVersion := "2.13.18"
ThisBuild / organization := "fr.cytech"
ThisBuild / version := "1.0.0"

name := "spark_data_integration"

libraryDependencies ++= Seq(
  "software.amazon.awssdk" % "s3" % "2.51.3",
  "org.apache.commons" % "commons-csv" % "1.14.1",
  "org.slf4j" % "slf4j-api" % "1.7.36",
  "org.scalatest" %% "scalatest" % "3.2.19" % Test
)
libraryDependencies += "org.slf4j" % "slf4j-simple" % "1.7.36" % Runtime
