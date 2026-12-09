from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("project4").getOrCreate()

data_path = "hdfs:///user/julietbremang/project4/Lion_collar_data_processed.csv"

lion_df = spark.read.csv(data_path, header=True, inferSchema=True, nullValue="NA")
lion_df.printSchema()
print("Rows:", lion_df.count())
lion_df.show(5, truncate=False, vertical=True)
print("Master:", spark.sparkContext.master)

spark.stop()
