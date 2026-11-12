import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, desc}
import org.apache.spark.sql.types.{BooleanType, StringType}

object BGLAnalyticsDemo {
  // Dataset complet (4,7M lignes) — chemins dédiés, isolés du pilote.
  val DefaultSourcePath = "hdfs://namenode:8020/data/bgl/parquet_v2"
  val DefaultAnalyticsOutputPath = "hdfs://namenode:8020/data/bgl/analytics_full/level_counts"

  // args: [inputPath] [outputPath] — optionnels, défauts = dataset complet.
  private def argOrDefault(args: Array[String], index: Int, default: String): String =
    args.lift(index).filter(_.nonEmpty).getOrElse(default)

  private def readLogs(spark: SparkSession, sourcePath: String): DataFrame = {
    spark.read.parquet(sourcePath)
  }

  private def validateSchema(logs: DataFrame): Unit = {
    val isParsedType = logs.schema("is_parsed").dataType
    val levelType = logs.schema("level").dataType
    require(isParsedType == BooleanType, s"is_parsed must be BooleanType, found $isParsedType")
    require(levelType == StringType, s"level must be StringType, found $levelType")
  }

  def aggregateLogsByLevel(logs: DataFrame): DataFrame = {
    logs
      .filter(col("is_parsed") === true)
      .filter(col("level").isNotNull)
      .groupBy("level")
      .count()
      .orderBy(desc("count"), col("level"))
  }

  def validateLevelCounts(levelCounts: DataFrame, expectedTotal: Long): Unit = {
    val categoryCount = levelCounts.count()
    require(categoryCount > 0, "Level-count output contains no categories")
    val aggregatedTotal = levelCounts
      .selectExpr("COALESCE(SUM(count), 0) AS total")
      .first()
      .getLong(0)
    require(
      aggregatedTotal == expectedTotal,
      s"Level-count total mismatch: expected $expectedTotal, found $aggregatedTotal"
    )
    println(
      s"Level-count validation succeeded: categories=$categoryCount, " +
        s"total=$aggregatedTotal"
    )
  }

  def main(args: Array[String]): Unit = {
    val sourcePath = argOrDefault(args, 0, DefaultSourcePath)
    val analyticsOutputPath = argOrDefault(args, 1, DefaultAnalyticsOutputPath)
    val spark = SparkSession.builder()
      .appName("BGL-Analytics-Demo")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val logs = readLogs(spark, sourcePath)
      require(logs.columns.contains("is_parsed"), "Missing required column: is_parsed")
      require(logs.columns.contains("level"), "Missing required column: level")
      validateSchema(logs)

      // These actions establish the common metrics for all three demonstrations.
      val totalRows = logs.count()
      val parsedRows = logs.filter(col("is_parsed") === true).count()
      val parsedRowsWithLevel = logs
        .filter(col("is_parsed") === true && col("level").isNotNull)
        .count()
      println(s"Total rows: $totalRows")
      println(s"Parsed logs: $parsedRows")
      println(s"Parsed logs with non-null level: $parsedRowsWithLevel")

      println("=== RDD API DEMONSTRATION ===")
      val logsRdd: RDD[Row] = logs.rdd
      // RDD transformations filter, map, and reduceByKey; count is an action.
      val parsedLogsByLevel = logsRdd
        .filter(row => row.getAs[Boolean]("is_parsed"))
        .filter(row => row.getAs[String]("level") != null)
        .map(row => row.getAs[String]("level") -> 1L)
        .reduceByKey(_ + _)

      val parsedLogCount = logsRdd
        .filter(row => row.getAs[Boolean]("is_parsed"))
        .count()
      println(s"Parsed logs counted with RDD count(): $parsedLogCount")
      println("RDD logs by level:")
      parsedLogsByLevel
        .collect()
        .sortBy { case (level, total) => (-total, level) }
        .foreach(println)

      println("=== DATAFRAME API DEMONSTRATION ===")
      // DataFrame transformations group and order parsed logs before show triggers execution.
      val dataFrameByLevel = aggregateLogsByLevel(logs)
      dataFrameByLevel.show(truncate = false)

      println(s"Writing level-count analytics to $analyticsOutputPath")
      dataFrameByLevel.write
        .mode("overwrite")
        .parquet(analyticsOutputPath)
      val persistedLevelCounts = spark.read.parquet(analyticsOutputPath)
      validateLevelCounts(persistedLevelCounts, parsedRowsWithLevel)
      println(
        s"Persisted level-count analytics: path=$analyticsOutputPath, " +
          s"categories=${persistedLevelCounts.count()}, " +
          s"totalLogs=$parsedRowsWithLevel"
      )

      println("=== SPARK SQL DEMONSTRATION ===")
      logs.createOrReplaceTempView("bgl_logs")
      // Spark SQL performs the same filtered aggregation and ordering as the DataFrame API.
      val sqlByLevel = spark.sql(
        """
          |SELECT level, COUNT(*) AS total
          |FROM bgl_logs
          |WHERE is_parsed = true AND level IS NOT NULL
          |GROUP BY level
          |ORDER BY total DESC, level
          |""".stripMargin
      )
      sqlByLevel.show(truncate = false)
    } finally {
      spark.stop()
    }
  }
}
