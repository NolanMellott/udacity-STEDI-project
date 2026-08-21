import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Script generated for node accelerometer_trusted
accelerometer_trusted_node1787256092692 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accelerometer_trusted_node1787256092692")

# Script generated for node step_trainer_trusted
step_trainer_trusted_node1787256072440 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="step_trainer_trusted_node1787256072440")

# Script generated for node Join
Join_node1787257163858 = Join.apply(frame1=accelerometer_trusted_node1787256092692, frame2=step_trainer_trusted_node1787256072440, keys1=["timestamp"], keys2=["sensorreadingtime"], transformation_ctx="Join_node1787257163858")

# Script generated for node Machine Learning Curated
MachineLearningCurated_node1787257193823 = glueContext.getSink(path="s3://nol-mell/machine_learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="MachineLearningCurated_node1787257193823")
MachineLearningCurated_node1787257193823.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
MachineLearningCurated_node1787257193823.setFormat("json")
MachineLearningCurated_node1787257193823.writeFrame(Join_node1787257163858)
job.commit()