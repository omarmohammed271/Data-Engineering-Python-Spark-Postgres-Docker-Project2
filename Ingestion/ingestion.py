from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName('Project2')
    .master('local[*]')
    .getOrCreate()
)

# print("Spark Version:", spark.version)

# spark.range(5).show()

# spark.stop()