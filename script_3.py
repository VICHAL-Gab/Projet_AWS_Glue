import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'OUTPUT_BUCKET', 'OUTPUT_PREFIX'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = args['OUTPUT_BUCKET']
prefix = args['OUTPUT_PREFIX']

processed = spark.read.parquet(
    "s3://" + bucket + "/" + prefix + "/staging/processed/"
)

#normalisation des colonnes en minuscules (cohérent avec tes jobs précédents)
processed = processed.toDF(*[c.lower() for c in processed.columns])

processed.write.mode("overwrite").parquet(
    "s3://" + bucket + "/" + prefix + "/final_dataset/"
)

job.commit()