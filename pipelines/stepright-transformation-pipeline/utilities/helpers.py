from pyspark.sql import SparkSession

def get_catalog():
    spark = SparkSession.getActiveSession()
    return spark.conf.get("stepright.catalog","dev")

def bronze_table(name):
    return f"{get_catalog()}.stepright.{name}"