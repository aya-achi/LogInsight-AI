ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.13.16"

lazy val root = (project in file("."))
  .settings(
    name := "bgl-kafka-producer",
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients" % "3.9.1"
    )
  )
