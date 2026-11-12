import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class BGLAnalyticsDemoSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override protected def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("BGLAnalyticsDemoSpec")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  override protected def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
      spark = null
    }
  }

  test("aggregates parsed logs with non-null levels") {
    val sparkSession = spark
    import sparkSession.implicits._

    val logs = Seq(
      (true, "ERROR"),
      (true, "INFO"),
      (true, "ERROR"),
      (false, "ERROR"),
      (true, null.asInstanceOf[String])
    ).toDF("is_parsed", "level")

    val result = BGLAnalyticsDemo.aggregateLogsByLevel(logs)
      .collect()
      .map(row => row.getString(0) -> row.getLong(1))
      .toSeq

    assert(result == Seq("ERROR" -> 2L, "INFO" -> 1L))
  }

  test("rejects an empty aggregation") {
    val sparkSession = spark
    import sparkSession.implicits._

    val logs = Seq(
      (false, "ERROR"),
      (true, null.asInstanceOf[String])
    ).toDF("is_parsed", "level")

    val result = BGLAnalyticsDemo.aggregateLogsByLevel(logs)
    intercept[IllegalArgumentException] {
      BGLAnalyticsDemo.validateLevelCounts(result, expectedTotal = 0L)
    }
  }

  test("rejects inconsistent aggregate totals") {
    val sparkSession = spark
    import sparkSession.implicits._

    val result = Seq(("ERROR", 2L)).toDF("level", "count")
    intercept[IllegalArgumentException] {
      BGLAnalyticsDemo.validateLevelCounts(result, expectedTotal = 3L)
    }
  }
}
