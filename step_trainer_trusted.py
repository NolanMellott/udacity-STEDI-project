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

# Script generated for node Step Trainer Landing
StepTrainerLanding_node1787252547030 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://nol-mell/step_trainer/landing/"], "recurse": True}, transformation_ctx="StepTrainerLanding_node1787252547030")

# Script generated for node Customer Curated
CustomerCurated_node1787252345706 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_curated", transformation_ctx="CustomerCurated_node1787252345706")

# Script generated for node Renamed keys for Inner Join
RenamedkeysforInnerJoin_node1787252800272 = ApplyMapping.apply(frame=StepTrainerLanding_node1787252547030, mappings=[("sensorreadingtime", "long", "sensorreadingtime", "long"), ("serialnumber", "string", "right_serialnumber", "string"), ("distancefromobject", "int", "right_distancefromobject", "int")], transformation_ctx="RenamedkeysforInnerJoin_node1787252800272")

# Script generated for node Inner Join
InnerJoin_node1787252495944 = Join.apply(frame1=CustomerCurated_node1787252345706, frame2=RenamedkeysforInnerJoin_node1787252800272, keys1=["serialnumber"], keys2=["right_serialnumber"], transformation_ctx="InnerJoin_node1787252495944")

# Script generated for node Remove Unwanted Fields
SqlQuery2597 = '''
select sensorreadingtime, right_serialnumber as serialnumber, right_distancefromobject as distancefromobject from myDataSource;
'''
RemoveUnwantedFields_node1787252612824 = sparkSqlQuery(glueContext, query = SqlQuery2597, mapping = {"myDataSource":InnerJoin_node1787252495944}, transformation_ctx = "RemoveUnwantedFields_node1787252612824")

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1787252699070 = glueContext.getSink(path="s3://nol-mell/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="StepTrainerTrusted_node1787252699070")
StepTrainerTrusted_node1787252699070.setCatalogInfo(catalogDatabase="stedi",catalogTableName="step_trainer_trusted")
StepTrainerTrusted_node1787252699070.setFormat("json")
StepTrainerTrusted_node1787252699070.writeFrame(RemoveUnwantedFields_node1787252612824)
job.commit()