from pyspark.sql import SparkSession

def get_catalog():
    spark = SparkSession.getActiveSession()
    return spark.conf.get("stepright.catalog","dev")

def landing_path(subfolder):
    return f"/Volumes/{get_catalog()}/stepright/landing/{subfolder}"