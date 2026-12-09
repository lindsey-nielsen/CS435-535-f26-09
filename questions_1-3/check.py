from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("project4-check").getOrCreate()
df = spark.read.csv("hdfs:///user/julietbremang/project4/Lion_collar_data_processed.csv",
                    header=True, inferSchema=True, nullValue="NA")
cols = ["Dist_human", "Dist_water", "ForShrub"]

print("Missing values")
df.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
           for c in df.columns[1:]]).show(vertical=True)

print("Ranges")
df.select(cols).summary().show()

steps = df.groupBy("step_id_").agg(
    F.count("*").alias("n"),
    F.sum(F.col("case_").cast("int")).alias("used"),
    *[(F.max(c) > F.min(c)).cast("int").alias(c + "_varies") for c in cols])

print("Rows and used points per step")
steps.groupBy("n", "used").count().orderBy(F.desc("count")).show(10)

print("Share of steps where each variable varies")
steps.select([F.avg(c + "_varies").alias(c) for c in cols]).show()

print("Used vs available means")
df.groupBy("Dry_season", "Night", "case_").agg(
    F.count("*").alias("n"), *[F.avg(c).alias(c) for c in cols]
).orderBy("Dry_season", "Night", "case_").show()

print("Lions:", df.select("id").distinct().count())
spark.stop()
