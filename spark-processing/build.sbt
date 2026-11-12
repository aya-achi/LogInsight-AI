ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val root = (project in file("."))
  .settings(
    name := "bgl-spark-processing",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.5" % "provided",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.5" % "provided",
      // Structured Streaming's kafka source needs KafkaConfigUpdater, which
      // lives in the streaming-kafka assembly jar, not in spark-sql-kafka.
      "org.apache.spark" %% "spark-streaming-kafka-0-10-assembly" % "3.5.5" % "provided",
      "org.scalatest" %% "scalatest" % "3.2.18" % Test
    ),

    Test / fork := true,
    // Java 17 module access: Spark's KryoSerializer reflectively registers
    // JDK classes (HeapByteBuffer, SerializedLambda, ...) which strong
    // encapsulation blocks. Same flags are passed to the driver/executors
    // at runtime via spark.driver/executor.extraJavaOptions.
    Test / javaOptions ++= Seq(
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    )
  )
