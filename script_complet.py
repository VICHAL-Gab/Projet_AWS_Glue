import sys
import logging

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from awsglue.context import GlueContext

from pyspark.context import SparkContext
from pyspark.sql import functions as F

# =========================================================
# GLUE INIT
# =========================================================

args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'OUTPUT_BUCKET'
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("GLUE_JOB")

GLUE_DATABASE = "etl_database"


# =========================================================
# CLASSE 1 - DataCleaner
# =========================================================

class DataCleaner:

    def __init__(self, df):
        self.df = df
        self.logger = logging.getLogger("DataCleaner")

    def cast_columns(self):
        # Format confirme par diagnostic : "01/12/2010 08:26" -> dd/MM/yyyy HH:mm
        # + trim pour supprimer espaces invisibles eventuels
        # quantity  -> deja bigint, pas de cast necessaire
        # unitprice -> deja double, pas de cast necessaire
        # customerid -> bigint, on cast en string
        self.df = (
            self.df
            .withColumn("customerid",  F.col("customerid").cast("string"))
            .withColumn("invoicedate",
                F.to_timestamp(
                    F.trim(F.col("invoicedate")),
                    "dd/MM/yyyy HH:mm"
                )
            )
        )
        parsed = self.df.filter(F.col("invoicedate").isNotNull()).count()
        total  = self.df.count()
        self.logger.info("[cast_columns] Dates parsees : " + str(parsed) + "/" + str(total))
        return self.df

    def remove_duplicates(self):
        before = self.df.count()
        self.df = self.df.dropDuplicates()
        after  = self.df.count()
        self.logger.info("[remove_duplicates] " + str(before - after) + " doublons supprimes.")
        return self.df

    def handle_missing_values(self):
        self.df = self.df.fillna({
            "description": "unknown_product",
            "country":     "unknown_country"
        })
        before = self.df.count()
        self.df = self.df.dropna(
            subset=["customerid", "quantity", "unitprice", "invoiceno", "stockcode"]
        )
        after = self.df.count()
        self.logger.info("[handle_missing_values] " + str(before - after) + " lignes supprimees.")
        return self.df

    def filter_valid_transactions(self):
        before = self.df.count()
        self.df = self.df.filter(~F.col("invoiceno").startswith("C"))
        self.df = self.df.filter(F.col("quantity")  > 0)
        self.df = self.df.filter(F.col("unitprice") > 0)
        after  = self.df.count()
        self.logger.info("[filter_valid_transactions] " + str(before - after) + " transactions invalides supprimees.")
        return self.df

    def clean_data(self):
        self.cast_columns()
        self.remove_duplicates()
        self.handle_missing_values()
        self.filter_valid_transactions()
        return self.df


# =========================================================
# CLASSE 2 - TransactionProcessor
# =========================================================

class TransactionProcessor:

    def __init__(self, df):
        self.df = df
        self.logger = logging.getLogger("TransactionProcessor")

    def calculate_total_amount(self):
        self.df = self.df.withColumn(
            "TotalAmount",
            F.col("quantity") * F.col("unitprice")
        )
        self.logger.info("[calculate_total_amount] Colonne TotalAmount ajoutee.")
        return self.df

    def group_by_country(self):
        df_country = self.df.groupBy("country").agg(
            F.round(F.sum("TotalAmount"), 2).alias("TotalSales"),
            F.countDistinct("invoiceno").alias("TotalTransactions")
        ).orderBy(F.desc("TotalSales"))
        self.logger.info("[group_by_country] Agregation par pays effectuee.")
        return df_country

    def aggregate_monthly_data(self):
        df_dated = self.df.filter(F.col("invoicedate").isNotNull())
        df_monthly = (
            df_dated
            .withColumn("MonthYear", F.date_format("invoicedate", "yyyy-MM"))
            .filter(F.col("MonthYear").isNotNull())
            .groupBy("MonthYear")
            .agg(
                F.round(F.sum("TotalAmount"), 2).alias("TotalMonthlySales"),
                F.countDistinct("invoiceno").alias("TotalTransactions")
            )
            .orderBy("MonthYear")
        )
        self.logger.info("[aggregate_monthly_data] Agregation mensuelle effectuee.")
        return df_monthly

    def calcul_stat_data(self):
        
        # Top produit France
        france_df = self.df.filter(F.col("country") == "France")
        
        top_product = (
            france_df
            .groupBy("description")
            .agg(F.sum("TotalAmount").alias("Total"))
            .orderBy(F.desc("Total"))
            .first()
        )
        produit = top_product["description"] if top_product else "N/A"

        # Heure de pointe
        df_with_hour = self.df.filter(
            F.col("invoicedate").isNotNull()
        ).withColumn(
            "Hour", F.hour(F.col("invoicedate"))
        ).filter(F.col("Hour").isNotNull())

        best_hour_row = (
            df_with_hour
            .groupBy("Hour")
            .count()
            .orderBy(F.desc("count"))
            .first()
        )
        heure = int(best_hour_row["Hour"]) if best_hour_row else -1

        self.logger.info("[calcul_stat_data] Top produit FR : " + str(produit) + " | Heure de pointe : " + str(heure) + "h")

        stats_df = spark.createDataFrame([{
            "top_produit_france": str(produit),
            "heure_de_pointe":    str(heure)
        }])
        return stats_df


# =========================================================
# CLASSE 3 - ETLPipeline
# =========================================================

class ETLPipeline:

    def __init__(self, df_sales):
        self.df             = df_sales
        self.monthly_report = None
        self.country_report = None
        self.stats_df       = None
        self.logger         = logging.getLogger("ETLPipeline")

    def run_pipeline(self):

        self.logger.info("=== ETAPE 1 : Nettoyage des donnees ===")
        cleaner = DataCleaner(self.df)
        self.df = cleaner.clean_data()
        self.logger.info("Nettoyage termine. Lignes restantes : " + str(self.df.count()))

        self.logger.info("=== ETAPE 2 : Calcul TotalAmount ===")
        processor = TransactionProcessor(self.df)
        processor.calculate_total_amount()
        self.df = processor.df

        self.logger.info("=== ETAPE 3 : Agregations ===")
        processor = TransactionProcessor(self.df)
        self.monthly_report = processor.aggregate_monthly_data()
        self.country_report = processor.group_by_country()
        self.stats_df       = processor.calcul_stat_data()

        self.logger.info("=== PIPELINE TERMINE AVEC SUCCES ===")

    def _cast_cols_to_string(self, df, cols):
        for c in cols:
            if c in df.columns:
                df = df.withColumn(c, F.col(c).cast("string"))
        return df

    def save_as_parquet(self, df, path, label):
        self.logger.info("[parquet] Ecriture " + label + " -> " + path)
        df.write.mode("overwrite").parquet(path)
        self.logger.info("[parquet] OK : " + label)

    def save_as_csv(self, df, path, label):
        self.logger.info("[csv] Ecriture " + label + " -> " + path)
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)
        self.logger.info("[csv] OK : " + label)

    def save_all_outputs(self, out_cleaned, out_monthly, out_country, out_stats):

        str_cols   = ["invoiceno", "stockcode", "customerid", "description", "country"]
        df_to_save = self._cast_cols_to_string(self.df, str_cols)
        self.save_as_parquet(df_to_save, out_cleaned, "cleaned_transactions")

        self.save_as_csv(self.monthly_report, out_monthly, "monthly_aggregation")
        self.save_as_csv(self.country_report, out_country, "country_aggregation")
        self.save_as_csv(self.stats_df,       out_stats,   "stats")


# =========================================================
# MAIN
# =========================================================

def main():

    logger.info("===== START GLUE JOB =====")

    output_bucket = args['OUTPUT_BUCKET']

    out_cleaned = "s3://" + output_bucket + "/output/cleaned_transactions/"
    out_monthly = "s3://" + output_bucket + "/output/monthly_aggregation/"
    out_country = "s3://" + output_bucket + "/output/country_aggregation/"
    out_stats   = "s3://" + output_bucket + "/output/stats/"

    logger.info("Lecture des tables depuis le Glue Data Catalog (etl_database)...")

    dyf_sales = glueContext.create_dynamic_frame.from_catalog(
        database   = GLUE_DATABASE,
        table_name = "vichalraw"
    )
    df_sales = dyf_sales.toDF()
    logger.info("vichalonline_retail_csv charge : " + str(df_sales.count()) + " lignes.")

    
    pipeline = ETLPipeline(df_sales)
    pipeline.run_pipeline()

    pipeline.save_all_outputs(out_cleaned, out_monthly, out_country, out_stats)

    logger.info("===== END JOB SUCCESS =====")


# =========================================================
# EXECUTION
# =========================================================

main()
job.commit()