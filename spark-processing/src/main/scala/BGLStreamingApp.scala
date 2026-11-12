
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException}

object BGLParser {
  val FieldCount = 10

  def parse(rawLog: String): Option[Array[String]] = {
    if (rawLog == null || rawLog.trim.isEmpty) {
      None
    } else {
      val fields = rawLog.trim.split("\\s+", FieldCount)
      if (fields.length == FieldCount && fields.last.nonEmpty) {
        Some(fields)
      } else {
        None
      }
    }
  }
}

object BGLStreamingApp {
  val DefaultOutputPath = "hdfs://namenode:8020/data/bgl/parquet"
  val DefaultCheckpointPath = "hdfs://namenode:8020/checkpoints/bgl"
  val StructuredColumnNames = Seq(
    "log_id",
    "raw_log",
    "kafka_timestamp",
    "is_parsed",
    "label",
    "timestamp",
    "date",
    "node",
    "time",
    "node_repeat",
    "type",
    "component",
    "level",
    "content"
  )

  def partitionedFrame(df: org.apache.spark.sql.DataFrame) =
    df.withColumn(
      "pdate",
      coalesce(col("date"), lit("(null)"))
    )

  def windowedFrame(df: org.apache.spark.sql.DataFrame) = {
    // Event time = BGL epoch seconds (`timestamp` field), not ingestion time.
    // kafka_timestamp would collapse all replayed rows into a few minutes.
    val eventTs = timestamp_seconds(col("`timestamp`").cast("long"))
    df.filter(col("is_parsed"))
      .withColumn("_event_ts", eventTs)
      .withWatermark("_event_ts", "2 minutes")
      .groupBy(
        window(col("_event_ts"), "1 minute").as("win"),
        col("level"),
        col("component")
      )
      .count()
      .select(
        col("win.start").as("window_start"),
        col("win.end").as("window_end"),
        col("level"),
        col("component"),
        col("count")
      )
  }

  def main(args: Array[String]): Unit = {

    val kafkaBootstrapServers =
      args.headOption.getOrElse("kafka:9092")

    val topic =
      args.lift(1).getOrElse("bgl-logs")

    val outputPath =
      args.lift(2).getOrElse(DefaultOutputPath)

    val checkpointLocation =
      args.lift(3).getOrElse(DefaultCheckpointPath)

    // Optional additional outputs:
    // args(4) = partitioned parquet path (partitionBy pdate)
    // args(5) = partitioned checkpoint path
    // args(6) = windowed-aggregation parquet path
    // args(7) = windowed checkpoint path
    val partitionedOutputPath = args.lift(4).filter(_.nonEmpty)
    val partitionedCheckpoint = args.lift(5).filter(_.nonEmpty)
    val windowsOutputPath = args.lift(6).filter(_.nonEmpty)
    val windowsCheckpoint = args.lift(7).filter(_.nonEmpty)

    // 1. Initialisation de Spark
    val spark = SparkSession.builder()
      .appName("BGL-Log-Streaming")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("=== BGL STREAMING APPLICATION ===")
    println(s"Kafka server : $kafkaBootstrapServers")
    println(s"Kafka topic  : $topic")

    // 2. Lecture du flux Kafka
    val kafkaStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrapServers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .load()

    // 3. Conservation des données Kafka et préparation du parsing BGL
    val rawLogsDataFrame = kafkaStream.select(
      col("key").cast("string").as("log_id"),
      col("value").cast("string").as("raw_log"),
      col("timestamp").as("kafka_timestamp")
    )

    val parseBgl = udf((rawLog: String) =>
      BGLParser.parse(rawLog).map(_.toSeq).getOrElse(Seq.empty[String])
    )

    // Le contenu peut contenir des espaces : seuls les neuf premiers séparateurs
    // sont utilisés afin de conserver tout le reste dans le champ content.
    val fieldsDataFrame = rawLogsDataFrame
      .withColumn("_bgl_fields", parseBgl(col("raw_log")))
      .withColumn(
        "is_parsed",
        size(col("_bgl_fields")) === lit(BGLParser.FieldCount)
      )

    val logsDataFrame = fieldsDataFrame
      .select(
        col("log_id"),
        col("raw_log"),
        col("kafka_timestamp"),
        col("is_parsed"),
        element_at(col("_bgl_fields"), 1).as("label"),
        element_at(col("_bgl_fields"), 2).as("timestamp"),
        element_at(col("_bgl_fields"), 3).as("date"),
        element_at(col("_bgl_fields"), 4).as("node"),
        element_at(col("_bgl_fields"), 5).as("time"),
        element_at(col("_bgl_fields"), 6).as("node_repeat"),
        element_at(col("_bgl_fields"), 7).as("type"),
        element_at(col("_bgl_fields"), 8).as("component"),
        element_at(col("_bgl_fields"), 9).as("level"),
        element_at(col("_bgl_fields"), 10).as("content")
      )

    // 4. Écriture des données structurées dans HDFS au format Parquet
    try {
      val baseQuery = logsDataFrame.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", outputPath)
        .option("checkpointLocation", checkpointLocation)
        .start()

      println(s"Streaming started. Writing Parquet to $outputPath")
      println(s"Checkpoint location: $checkpointLocation")

      var partitionedQuery: StreamingQuery = null
      if (partitionedOutputPath.isDefined && partitionedCheckpoint.isDefined) {
        partitionedQuery = partitionedFrame(logsDataFrame).writeStream
          .format("parquet")
          .outputMode("append")
          .partitionBy("pdate")
          .option("path", partitionedOutputPath.get)
          .option("checkpointLocation", partitionedCheckpoint.get)
          .start()
        println(
          s"Partitioned streaming started. Writing Parquet to " +
            s"${partitionedOutputPath.get} (partitionBy pdate)"
        )
        println(s"Checkpoint location: ${partitionedCheckpoint.get}")
      }

      var windowsQuery: StreamingQuery = null
      if (windowsOutputPath.isDefined && windowsCheckpoint.isDefined) {
        windowsQuery = windowedFrame(logsDataFrame).writeStream
          .format("parquet")
          .outputMode("append")
          .option("path", windowsOutputPath.get)
          .option("checkpointLocation", windowsCheckpoint.get)
          .start()
        println(
          s"Windowed aggregation started. Writing Parquet to " +
            s"${windowsOutputPath.get}"
        )
        println(s"Checkpoint location: ${windowsCheckpoint.get}")
      }

      spark.streams.awaitAnyTermination()
    } catch {
      case exception: StreamingQueryException =>
        System.err.println(s"Streaming/HDFS error: ${exception.getMessage}")
        exception.printStackTrace(System.err)
        throw exception
      case exception: InterruptedException =>
        System.err.println("Streaming query interrupted.")
        Thread.currentThread().interrupt()
        throw exception
    } finally {
      spark.streams.active.foreach(_.stop())
    }
  }
}
