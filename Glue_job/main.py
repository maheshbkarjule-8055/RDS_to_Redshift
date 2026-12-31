import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql import functions as F

# Function to execute Spark SQL on DynamicFrames
def sparkSqlQuery(glueContext, query, mapping, transformation_ctx):

    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)

    result = spark.sql(query)

    return DynamicFrame.fromDF(
        result,
        glueContext,
        transformation_ctx
    )


# Initialize Glue job
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# --------------------------------------------------
# 1. Read orders table from MySQL
# --------------------------------------------------

orders_dynamic_frame = glueContext.create_dynamic_frame.from_options(
    connection_type="mysql",
    connection_options={
        "useConnectionProperties": "true",
        "dbtable": "orders",
        "connectionName": "Mysql connection new"
    },
    transformation_ctx="orders_dynamic_frame"
)


# --------------------------------------------------
# 2. Read fetch_details table from MySQL
# --------------------------------------------------

fetch_details_dynamic_frame = glueContext.create_dynamic_frame.from_options(
    connection_type="mysql",
    connection_options={
        "useConnectionProperties": "true",
        "dbtable": "fetch_details",
        "connectionName": "Mysql connection new"
    },
    transformation_ctx="fetch_details_dynamic_frame"
)


# --------------------------------------------------
# 3. Incremental SQL query
# --------------------------------------------------

SqlQuery920 = """
SELECT *
FROM orders
WHERE order_last_updated >
(
    SELECT COALESCE(
        MAX(last_fetched),
        TIMESTAMP '1900-01-01 00:00:00'
    )
    FROM fetch_details
    WHERE tablename = 'orders'
)
"""


filtered_orders_dynamic_frame = sparkSqlQuery(
    glueContext,
    query=SqlQuery920,
    mapping={
        "orders": orders_dynamic_frame,
        "fetch_details": fetch_details_dynamic_frame
    },
    transformation_ctx="filtered_orders_dynamic_frame"
)


# --------------------------------------------------
# 4. Convert DynamicFrame to DataFrame
# --------------------------------------------------

filtered_orders_df = filtered_orders_dynamic_frame.toDF()

filtered_orders_df = filtered_orders_df.coalesce(1)


filtered_orders_dynamic_frame_single_file = DynamicFrame.fromDF(
    filtered_orders_df,
    glueContext,
    "filtered_orders_dynamic_frame_single_file"
)


# --------------------------------------------------
# 5. Write incremental data into S3
# --------------------------------------------------

AmazonS3_node = glueContext.getSink(
    path="s3://retail-project-demo/orders/landing/Parquet/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="AmazonS3_node"
)

AmazonS3_node.setCatalogInfo(
    catalogDatabase="retail-project",
    catalogTableName="orders"
)

AmazonS3_node.setFormat("glueparquet")

AmazonS3_node.writeFrame(
    filtered_orders_dynamic_frame_single_file
)


# --------------------------------------------------
# 6. Find maximum timestamp from orders table
# --------------------------------------------------

max_timestamp_df = orders_dynamic_frame.toDF().agg(
    F.max("order_last_updated").alias("max_order_last_updated")
)

max_order_last_updated = max_timestamp_df.collect()[0][
    "max_order_last_updated"
]

print(f"Max order_last_updated: {max_order_last_updated}")


# --------------------------------------------------
# 7. Prepare data for fetch_details insert
# --------------------------------------------------

if max_order_last_updated is not None:

    insert_data = [
        (max_order_last_updated, "orders")
    ]

    insert_df = spark.createDataFrame(
        insert_data,
        ["last_fetched", "tablename"]
    )

    insert_df.show()


    # Convert DataFrame into DynamicFrame
    insert_dynamic_frame = DynamicFrame.fromDF(
        insert_df,
        glueContext,
        "insert_dynamic_frame"
    )


    # --------------------------------------------------
    # 8. Insert latest timestamp into MySQL
    # --------------------------------------------------

    glueContext.write_dynamic_frame.from_options(
        frame=insert_dynamic_frame,
        connection_type="mysql",
        connection_options={
            "useConnectionProperties": "true",
            "dbtable": "fetch_details",
            "connectionName": "Mysql connection new"
        },
        transformation_ctx="insert_orders_fetch_details"
    )


# --------------------------------------------------
# 9. Commit Glue job
# --------------------------------------------------

job.commit()
