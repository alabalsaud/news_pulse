"""Spark Structured Streaming job for News Pulse."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructField, StructType, StringType, TimestampType

INCOMING = "data/incoming"

STOP_WORDS = [
    "the", "and", "for", "with", "that", "this", "from", "are", "was", "were", "has", "have",
    "had", "you", "your", "about", "into", "after", "before", "over", "under", "than", "then",
    "they", "their", "his", "her", "its", "not", "but", "out", "who", "what", "when", "where",
    "why", "how", "will", "can", "could", "would", "should", "new", "says", "said", "say",
    "more", "been", "also", "our", "all", "one", "two", "three", "live", "news"
]


def get_spark(app_name="NewsPulse"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def build_stream(spark):
    schema = StructType([
        StructField("source", StringType(), True),
        StructField("title", StringType(), True),
        StructField("url", StringType(), True),
        StructField("ts", TimestampType(), True),
    ])
    return spark.readStream.schema(schema).json(INCOMING).filter(F.col("title").isNotNull())


def start_queries(spark):
    stream = build_stream(spark)

    by_source = (
        stream.groupBy("source").count()
        .writeStream.outputMode("complete")
        .format("memory")
        .queryName("by_source")
        .option("checkpointLocation", "data/checkpoints/by_source")
        .start()
    )

    by_window = (
        stream.withWatermark("ts", "2 hours")
        .groupBy(F.window("ts", "1 hour"))
        .count()
        .select(
            F.col("window.start").alias("hour_start"),
            F.col("window.end").alias("hour_end"),
            F.col("count"),
        )
        .writeStream.outputMode("complete")
        .format("memory")
        .queryName("by_window")
        .option("checkpointLocation", "data/checkpoints/by_window")
        .start()
    )

    words = (
        stream.select(F.explode(F.split(F.lower(F.regexp_replace("title", r"[^A-Za-z ]", " ")), r"\s+")).alias("word"))
        .filter(F.length("word") > 2)
        .filter(~F.col("word").isin(STOP_WORDS))
    )

    top_words = (
        words.groupBy("word").count()
        .writeStream.outputMode("complete")
        .format("memory")
        .queryName("top_words")
        .option("checkpointLocation", "data/checkpoints/top_words")
        .start()
    )

    return [by_source, by_window, top_words]


if __name__ == "__main__":
    spark = get_spark()
    queries = start_queries(spark)
    print("Started streaming queries: by_source, by_window, top_words")
    spark.streams.awaitAnyTermination()
