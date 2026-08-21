import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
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

# Script generated for node Customer Trusted
CustomerTrusted_node1787245655031 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1787245655031")

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1787245655676 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AccelerometerLanding_node1787245655676")

# Script generated for node Inner Join
InnerJoin_node1787245724038 = Join.apply(frame1=CustomerTrusted_node1787245655031, frame2=AccelerometerLanding_node1787245655676, keys1=["email"], keys2=["user"], transformation_ctx="InnerJoin_node1787245724038")

# Script generated for node Drop Fields and Duplicates
SqlQuery2477 = '''
select distinct customername, email, phone, birthday, serialnumber, registrationdate,
lastupdatedate, sharewithresearchasofdate, sharewithpublicasofdate, sharewithfriendsasofdate
from myDataSource;
'''
DropFieldsandDuplicates_node1787246122347 = sparkSqlQuery(glueContext, query = SqlQuery2477, mapping = {"myDataSource":InnerJoin_node1787245724038}, transformation_ctx = "DropFieldsandDuplicates_node1787246122347")

# Script generated for node Customer Curated
CustomerCurated_node1787246369453 = glueContext.getSink(path="s3://nol-mell/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="CustomerCurated_node1787246369453")
CustomerCurated_node1787246369453.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customer_curated")
CustomerCurated_node1787246369453.setFormat("json")
CustomerCurated_node1787246369453.writeFrame(DropFieldsandDuplicates_node1787246122347)
job.commit()