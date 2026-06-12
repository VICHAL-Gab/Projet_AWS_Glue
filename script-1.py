import sys
import logging

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'OUTPUT_BUCKET', 'OUTPUT_PREFIX'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

GLUE_DATABASE = "etl_database"


class DataCleaner:

    def __init__(self, df):
        self.df = df

    def cast_columns(self):

        self.df = (
            self.df
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unitprice", F.col("unitprice").cast("double"))
            .withColumn("customerid", F.col("customerid").cast("string"))
            .withColumn(
                "invoicedate",
                F.to_timestamp(
                    F.trim(F.col("invoicedate")),
                    "dd/MM/yyyy HH:mm"
                )
            )
        )

        return self.df

    def remove_duplicates(self):

        self.df = self.df.dropDuplicates()

        return self.df

    def handle_missing_values(self):

        self.df = self.df.fillna(
            {
                "description": "unknown_product",
                "country": "unknown_country"
            }
        )

        self.df = self.df.dropna(
            subset=[
                "customerid",
                "quantity",
                "unitprice",
                "invoiceno",
                "stockcode"
            ]
        )

        return self.df

    def filter_valid_transactions(self):

        self.df = self.df.filter(
            ~F.col("invoiceno").startswith("C")
        )

        self.df = self.df.filter(
            F.col("quantity") > 0
        )

        self.df = self.df.filter(
            F.col("unitprice") > 0
        )

        return self.df

    def clean_data(self):

        self.cast_columns()
        self.remove_duplicates()
        self.handle_missing_values()
        self.filter_valid_transactions()

        return self.df


sales = glueContext.create_dynamic_frame.from_catalog(
    database="etl_database",
    table_name="vichalonline_retail_csv"
).toDF()

# IMPORTANT : normalisation des colonnes en minuscule dès le départ
sales = sales.toDF(*[c.lower() for c in sales.columns])

cleaner = DataCleaner(sales)

df_clean = cleaner.clean_data()

bucket = args['OUTPUT_BUCKET']
prefix = args['OUTPUT_PREFIX']

df_clean.write.mode("overwrite").parquet(
    "s3://" + bucket + "/" + prefix + "/staging/cleaned/"
)

job.commit()