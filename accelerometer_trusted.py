import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Customer Trusted
CustomerTrusted_node1787245655031 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1787245655031")

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1787277761753 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://nol-mell/accelerometer/landing/"], "recurse": True}, transformation_ctx="AccelerometerLanding_node1787277761753")

# Script generated for node SQL Query
SqlQuery2669 = '''
select * from cust join accel on cust.email = accel.user;
'''
SQLQuery_node1787270613409 = sparkSqlQuery(glueContext, query = SqlQuery2669, mapping = {"cust":CustomerTrusted_node1787245655031, "accel":AccelerometerLanding_node1787277761753}, transformation_ctx = "SQLQuery_node1787270613409")

# Script generated for node Drop Unwanted Rows
SqlQuery2668 = '''
select user, timestamp, x, y, z from myDataSource;
'''
DropUnwantedRows_node1787246122347 = sparkSqlQuery(glueContext, query = SqlQuery2668, mapping = {"myDataSource":SQLQuery_node1787270613409}, transformation_ctx = "DropUnwantedRows_node1787246122347")

# Script generated for node Acceleromoter Trusted
EvaluateDataQuality().process_rows(frame=DropUnwantedRows_node1787246122347, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1787245638351", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AcceleromoterTrusted_node1787246369453 = glueContext.getSink(path="s3://nol-mell/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AcceleromoterTrusted_node1787246369453")
AcceleromoterTrusted_node1787246369453.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AcceleromoterTrusted_node1787246369453.setFormat("json")
AcceleromoterTrusted_node1787246369453.writeFrame(DropUnwantedRows_node1787246122347)
job.commit()