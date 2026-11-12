import org.scalatest.funsuite.AnyFunSuite

class BGLParserSpec extends AnyFunSuite {

  test("defines the complete structured output schema") {
    assert(BGLStreamingApp.StructuredColumnNames == Seq(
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
    ))
  }

  test("parses a normal BGL line into exactly ten fields") {
    val parsed = BGLParser.parse(
      "- 1117838570 2005.06.03 R02-M1-N0-C:J12-U11 " +
        "2005-06-03-15.42.50.363779 R02-M1-N0-C:J12-U11 RAS KERNEL INFO " +
        "instruction cache parity error corrected"
    )

    assert(parsed.isDefined)
    assert(parsed.get.length == BGLParser.FieldCount)
    assert(parsed.get.sameElements(Array(
      "-",
      "1117838570",
      "2005.06.03",
      "R02-M1-N0-C:J12-U11",
      "2005-06-03-15.42.50.363779",
      "R02-M1-N0-C:J12-U11",
      "RAS",
      "KERNEL",
      "INFO",
      "instruction cache parity error corrected"
    )))
  }

  test("preserves spaces, paths, and punctuation in content") {
    val parsed = BGLParser.parse(
      "- 1117840660 2005.06.03 R26-M0-NC-I:J18-U11 " +
        "2005-06-03-16.17.40.190183 R26-M0-NC-I:J18-U11 RAS APP FATAL " +
        "ciod: Error loading /p/gb2/stella/RAPTOR/65641/raptor: " +
        "invalid or missing program image, No such file or directory"
    )

    assert(parsed.exists(_.last ==
      "ciod: Error loading /p/gb2/stella/RAPTOR/65641/raptor: " +
        "invalid or missing program image, No such file or directory"))
  }

  test("preserves repeated internal spaces in content") {
    val parsed = BGLParser.parse(
      "- 1 2005.06.03 NODE TIME REPEAT TYPE COMPONENT LEVEL " +
        "message  with   repeated spaces"
    )

    assert(parsed.exists(_.last == "message  with   repeated spaces"))
  }

  test("accepts unusual field values when the line remains structurally valid") {
    val parsed = BGLParser.parse(
      "UNUSUAL 0 0000.00.00 NULL 00:00 NULL UNKNOWN COMPONENT UNKNOWN " +
        "content with a value"
    )

    assert(parsed.isDefined)
    assert(parsed.get.length == BGLParser.FieldCount)
  }

  test("rejects empty lines") {
    assert(BGLParser.parse("") == None)
    assert(BGLParser.parse("   \t") == None)
  }

  test("rejects lines with fewer than ten fields") {
    assert(BGLParser.parse("- 1117838570 2005.06.03 NODE TIME REPEAT TYPE COMPONENT") == None)
  }

  test("rejects lines without content") {
    assert(BGLParser.parse(
      "- 1117838570 2005.06.03 NODE TIME REPEAT TYPE COMPONENT LEVEL"
    ) == None)
  }
}
