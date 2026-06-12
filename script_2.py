import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(
    sys.argv,
    ['JOB_NAME', 'OUTPUT_BUCKET', 'OUTPUT_PREFIX']
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = args['OUTPUT_BUCKET']
prefix = args['OUTPUT_PREFIX']

df = spark.read.parquet(
    "s3://" + bucket + "/" + prefix + "/staging/cleaned/"
)


class TransactionProcessor:

    def __init__(self, df):
        self.df = df

    def calculate_total_amount(self):

        self.df = self.df.withColumn(
            "totalamount",
            F.col("quantity") * F.col("unitprice")
        )

        return self.df

    def group_by_country(self):

        return (
            self.df
            .groupBy("country")
            .agg(
                F.round(
                    F.sum("totalamount"),
                    2
                ).alias("totalsales"),

                F.countDistinct("invoiceno")
                .alias("totaltransactions")
            )
        )

    def aggregate_monthly_data(self):

        return (
            self.df
            .withColumn(
                "monthyear",
                F.date_format(
                    F.col("invoicedate"),
                    "yyyy-MM"
                )
            )
            .groupBy("monthyear")
            .agg(
                F.round(
                    F.sum("totalamount"),
                    2
                ).alias("totalmonthlysales"),

                F.countDistinct("invoiceno")
                .alias("totaltransactions")
            )
        )

    def calcul_stat_data(self):

        # Top produit en France
        france_df = self.df.filter(
            F.col("country") == "France"
        )

        top_product = (
            france_df
            .groupBy("description")
            .agg(
                F.sum("totalamount").alias("total")
            )
            .orderBy(F.desc("total"))
            .first()
        )

        produit = (
            top_product["description"]
            if top_product
            else "N/A"
        )

        # Heure de pointe
        df_with_hour = (
            self.df
            .filter(F.col("invoicedate").isNotNull())
            .withColumn(
                "hour",
                F.hour(F.col("invoicedate"))
            )
            .filter(F.col("hour").isNotNull())
        )

        best_hour_row = (
            df_with_hour
            .groupBy("hour")
            .count()
            .orderBy(F.desc("count"))
            .first()
        )

        heure = (
            int(best_hour_row["hour"])
            if best_hour_row
            else -1
        )

        print(
            f"[calcul_stat_data] "
            f"Top produit FR : {produit} | "
            f"Heure de pointe : {heure}h"
        )

        stats_df = spark.createDataFrame(
            [{
                "top_produit_france": str(produit),
                "heure_de_pointe": str(heure)
            }]
        )

        return stats_df


processor = TransactionProcessor(df)

processor.calculate_total_amount()

df_processed = processor.df

monthly = processor.aggregate_monthly_data()

country = processor.group_by_country()

stats = processor.calcul_stat_data()

# Écriture des datasets

df_processed.write.mode("overwrite").parquet(
    "s3://" + bucket + "/" + prefix + "/staging/processed/"
)

monthly.write.mode("overwrite").csv(
    "s3://" + bucket + "/" + prefix + "/staging/monthly/",
    header=True
)

country.write.mode("overwrite").csv(
    "s3://" + bucket + "/" + prefix + "/staging/country/",
    header=True
)

stats.write.mode("overwrite").csv(
    "s3://" + bucket + "/" + prefix + "/staging/stats/",
    header=True
)

job.commit()