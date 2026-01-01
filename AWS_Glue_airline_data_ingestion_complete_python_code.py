import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
import re

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# Script generated for node daily_flights_data
daily_flights_data_node1765494471951 = (
    glueContext.create_dynamic_frame.from_catalog 
    (
        database="airline-datamart", 
        table_name="daily_flights", 
        transformation_ctx="daily_flights_data_node1765494471951"
    )
)

# Script generated for node airport_dim
airport_dim_node1765494866069 = glueContext.create_dynamic_frame.from_catalog(database="airline-datamart", table_name="dev_airlines_airports_dim", redshift_tmp_dir="s3://temp-gds-files1/airline-dim/",transformation_ctx="airport_dim_node1765494866069")

# Script generated for node Filter
Filter_node1765494628657 = Filter.apply(frame=daily_flights_data_node1765494471951, f=lambda row: (row["depdelay"] >= 60), transformation_ctx="Filter_node1765494628657")

# Script generated for node Join_for_dept_airport
Filter_node1765494628657DF = Filter_node1765494628657.toDF()
airport_dim_node1765494866069DF = airport_dim_node1765494866069.toDF()
Join_for_dept_airport_node1765494985093 = DynamicFrame.fromDF(Filter_node1765494628657DF.join(airport_dim_node1765494866069DF, (Filter_node1765494628657DF['originairportid'] == airport_dim_node1765494866069DF['airport_id']), "left"), glueContext, "Join_for_dept_airport_node1765494985093")

# Script generated for node modify_dept_airport_columns
modify_dept_airport_columns_node1765495056124 = ApplyMapping.apply(frame=Join_for_dept_airport_node1765494985093, mappings=[("depdelay", "long", "dep_delay", "bigint"), ("arrdelay", "long", "arr_delay", "bigint"), ("destairportid", "long", "destairportid", "long"), ("carrier", "string", "carrier", "string"), ("city", "string", "dep_city", "string"), ("name", "string", "dep_airport", "string"), ("state", "string", "dep_state", "string")], transformation_ctx="modify_dept_airport_columns_node1765495056124")

# Script generated for node Join_for_arrival_airport
modify_dept_airport_columns_node1765495056124DF = modify_dept_airport_columns_node1765495056124.toDF()
airport_dim_node1765494866069DF = airport_dim_node1765494866069.toDF()
Join_for_arrival_airport_node1765495252325 = DynamicFrame.fromDF(modify_dept_airport_columns_node1765495056124DF.join(airport_dim_node1765494866069DF, (modify_dept_airport_columns_node1765495056124DF['destairportid'] == airport_dim_node1765494866069DF['airport_id']), "left"), glueContext, "Join_for_arrival_airport_node1765495252325")

# Script generated for node modify_arrival_airport_columns
modify_arrival_airport_columns_node1765495312879 = ApplyMapping.apply(frame=Join_for_arrival_airport_node1765495252325, mappings=[("carrier", "string", "carrier", "string"), ("dep_state", "string", "dep_state", "string"), ("state", "string", "arr_state", "string"), ("arr_delay", "bigint", "arr_delay", "long"), ("city", "string", "arr_city", "string"), ("name", "string", "arr_airport", "string"), ("dep_city", "string", "dep_city", "string"), ("dep_delay", "bigint", "dep_delay", "long"), ("dep_airport", "string", "dep_airport", "string")], transformation_ctx="modify_arrival_airport_columns_node1765495312879")

# Script generated for node redshift_target_table
redshift_target_table_node1765495363488 = glueContext.write_dynamic_frame.from_catalog(frame=modify_arrival_airport_columns_node1765495312879, database="airline-datamart", table_name="dev_airlines_daily_flights_fact", redshift_tmp_dir="s3://temp-gds-files1/airline-fact/",additional_options={"aws_iam_role": "arn:aws:iam::487724063895:role/service-role/AmazonRedshift-CommandsAccessRole-20251211T145215"}, transformation_ctx="redshift_target_table_node1765495363488")

job.commit()