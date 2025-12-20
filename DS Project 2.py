#!/usr/bin/env python
# coding: utf-8

# # DS 2002 – Project 2 
# ### Shepherd Crisp
# 
# Re-creation of the Project 1 star schema using a local PySpark + Delta stack. (Bronze → Silver → Gold, streaming fact, validation, business value)

# ## Mission context & star schema
# - **Business process:** AdventureWorks customer engagement from anonymous web events through purchase intent.
# - **Grain:** one record per `web_event` (customer_id, event_time, event_type, page).
# - **Fact:** streaming `web_events` JSON micro-batches integrated with four dimensions.
# - **Dimensions & sources:**
#   | Dim | Source | Notes |
#   |-----|--------|-------|
#   | `dim_customers` | MySQL AdventureWorks DW | JDBC incremental load with surrogate keys. |
#   | `dim_date` | MySQL AdventureWorks DW | Used for holiday/fiscal logic + referential integrity. |
#   | `dim_products` | CSV under `data/files/` | File-source requirement with explicit schema. |
#   | `dim_event_page` | MongoDB Atlas (`web_events`) | NoSQL connector; dedup + surrogate keys. |
# - **Fact integration:** Structured Streaming (3 JSON batches) → Bronze Delta → Silver joins → Gold analytics queries.
# - **Fix from Project 1:** This rebuild satisfies the "3 source" rubric item (relational + NoSQL + file + streaming fact) that was missed in Project 1 feedback. First file for Project 2 became corrupted/unable to open when trying to upload to github so this is the rebuilt version I constructed.
# 

# ## 0. Environment & notebook controls
# Run this notebook with the `pysparkenv` kernel and Java 11.
# 
# - **Objective:** reproduce Databricks-like capabilities locally per instructor guidance (Lab 6 PySpark stack).
# - **Inputs:** Conda env `pysparkenv`, Java 11, Delta + Mongo + MySQL connectors stored under `project2_rebuild` (override with `export PROJECT2_ROOT=~/Desktop/project2` when running the final submission notebook).
# - **Validation:** prints confirm kernel executable, `JAVA_HOME`, and `java -version` before Spark spins up; workspace path echo proves Java 11 + pysparkenv are active.

# In[1]:


import os, sys, subprocess
from pathlib import Path

JAVA11_HOME = Path('/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home')
os.environ['JAVA_HOME'] = str(JAVA11_HOME)
os.environ['PATH'] = f"{JAVA11_HOME}/bin:" + os.environ.get('PATH', '')
PYSPARK_PY = '/opt/anaconda3/envs/pysparkenv/bin/python'
os.environ['PYSPARK_PYTHON'] = PYSPARK_PY
os.environ['PYSPARK_DRIVER_PYTHON'] = PYSPARK_PY

PROJECT_ROOT = Path(os.environ.get('PROJECT2_ROOT','/Users/shepherdcrisp/project2_rebuild')).expanduser().resolve()
PROJECT_ROOT.mkdir(parents=True, exist_ok=True)
os.chdir(PROJECT_ROOT)
print('Working directory forced to:', Path.cwd())
print('Kernel executable:', sys.executable)
print('JAVA_HOME:', os.environ['JAVA_HOME'])
print(subprocess.check_output(['java','-version'], stderr=subprocess.STDOUT).decode())


# ### Dependency sanity check + path constants
# Create folder placeholders so downstream code does not fail if they do not exist yet.
# 
# - **Objective:** centralize filesystem constants for Bronze/Silver/Gold, streaming landing/checkpoint folders, and metadata watermarks.

# In[2]:


import json, math, shutil
from datetime import datetime, date
from pathlib import Path

from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window

DATA_DIR = PROJECT_ROOT / 'data'
LAKEHOUSE_DIR = PROJECT_ROOT / 'lakehouse'
BRONZE_DIR = LAKEHOUSE_DIR / 'bronze'
SILVER_DIR = LAKEHOUSE_DIR / 'silver'
GOLD_DIR = LAKEHOUSE_DIR / 'gold'
STREAM_DIR = DATA_DIR / 'stream'
STREAM_HOLD_DIR = DATA_DIR / 'hold'
STREAM_LANDING_DIR = STREAM_DIR / 'landing'
STREAM_PROCESSED_DIR = STREAM_DIR / 'processed'
METADATA_DIR = PROJECT_ROOT / 'notebooks' / 'metadata'

for path in [DATA_DIR, LAKEHOUSE_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR,
             STREAM_DIR, STREAM_HOLD_DIR, STREAM_LANDING_DIR, STREAM_PROCESSED_DIR,
             METADATA_DIR]:
    path.mkdir(parents=True, exist_ok=True)

print('DATA_DIR:', DATA_DIR)
print('LAKEHOUSE_DIR:', LAKEHOUSE_DIR)
print('Stream landing dir:', STREAM_LANDING_DIR)
print('Metadata dir:', METADATA_DIR)


# ## 1. Spark session (Delta + JDBC + Mongo connectors)
# - **Objective:** start a SparkSession wired with Delta Lake, MongoDB, and MySQL drivers to mimic the Databricks runtime locally
# - **Outputs:** Singleton Spark session with WARN logging to keep notebook output readable
# - **Validation:** `spark.range(5).show()` both proves the context works and captures evidence for the grading checklist

# In[3]:


from pyspark.sql import SparkSession

spark_packages = [
    'io.delta:delta-spark_2.12:3.1.0',
    'org.mongodb.spark:mongo-spark-connector_2.12:10.3.0',
    'com.mysql:mysql-connector-j:9.1.0'
]

builder = (
    SparkSession.builder
    .appName('DS2002_Project2_Local_Lakehouse')
    .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
    .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
    .config('spark.sql.shuffle.partitions','8')
    .config('spark.sql.session.timeZone','UTC')
    .config('spark.jars.packages', ','.join(spark_packages))
)

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel('WARN')
print('Spark version:', spark.version)
spark.range(5).show()


# ### Helper utilities

# In[4]:


from typing import Dict, Any, List

MYSQL_WATERMARK_FILE = METADATA_DIR / 'mysql_watermarks.json'

def load_watermarks() -> Dict[str, Any]:
    return json.loads(MYSQL_WATERMARK_FILE.read_text()) if MYSQL_WATERMARK_FILE.exists() else {}

def persist_watermarks(watermarks: Dict[str, Any]) -> None:
    MYSQL_WATERMARK_FILE.write_text(json.dumps(watermarks, indent=2))

def delta_row_count(path: Path) -> int:
    return spark.read.format('delta').load(str(path)).count() if path.exists() else 0

def summarize_missing_keys(df, cols: List[str]) -> None:
    exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f'missing_{c}') for c in cols]
    df.select(*exprs).show(truncate=False)

mysql_watermarks = load_watermarks()
print('Loaded JDBC watermarks:', mysql_watermarks)


# ### Source connection config: Credential + path documentation
# - **Objective:** parameterize JDBC, MongoDB, and file-based credentials/URLs instead of hard-coding them in multiple cells.

# #### Relational + NoSQL connectivity tests
# - **Objective:** prove raw driver connectivity (outside Spark) using SQLAlchemy/pymysql and pymongo before launching Spark readers.

# In[5]:


MYSQL_USER = os.environ.get('MYSQL_USER','root')
MYSQL_PASSWORD = os.environ.get('MYSQL_PWD','shep1234')
MYSQL_HOST = os.environ.get('MYSQL_HOST','localhost')
MYSQL_PORT = os.environ.get('MYSQL_PORT','3306')
MYSQL_DB = os.environ.get('MYSQL_DB','adventureworks_dw')
MYSQL_JDBC_URL = f'jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC'

MONGO_USER = os.environ.get('MONGO_USER','sscrisp2004_db_user')
MONGO_PASSWORD = os.environ.get('MONGO_PASS','shep1234')
MONGO_HOST = 'ds2002.yh7sc51.mongodb.net'
MONGO_DB = 'adventureworks_mongo'
MONGO_URI = f'mongodb+srv://{MONGO_USER}:{MONGO_PASSWORD}@{MONGO_HOST}/?retryWrites=true&w=majority&appName=ds2002'

WEB_EVENTS_MASTER = DATA_DIR / 'stream' / 'web_events.json'

mysql_available_tables = []

print('MySQL URL:', MYSQL_JDBC_URL)
print('Mongo URI (masked):', MONGO_URI.replace(MONGO_PASSWORD, '***'))
print('Web events JSON:', WEB_EVENTS_MASTER)


# In[6]:


from sqlalchemy import create_engine, text as sql_text
from pymongo import MongoClient

mysql_engine = create_engine(f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}")
with mysql_engine.connect() as conn:
    mysql_version = conn.execute(sql_text("SELECT VERSION() AS version"))
    mysql_tables_result = conn.execute(sql_text("SHOW TABLES"))
    mysql_available_tables = [row[0] for row in mysql_tables_result]
    print('MySQL version:', mysql_version.fetchone()[0])
    print('Sample MySQL tables:', mysql_available_tables[:5])

mongo_client = MongoClient(MONGO_URI)
mongo_db = mongo_client[MONGO_DB]
mongo_collections = mongo_db.list_collection_names()
print('Mongo collections:', mongo_collections)
if 'web_events' in mongo_collections:
    print('Mongo web_events sample count:', mongo_db['web_events'].count_documents({}))


# ## 2. Bronze layer – raw ingestion
# - **Objective:** land each raw source (JDBC, Mongo, DBFS-style files, and streaming facts) into Delta tables
# - **Inputs:** systems defined above plus Auto Loader directories that simulate Databricks `cloudFiles` behavior
# - **Outputs:** four dimension landing zones and one fact landing zone located under `lakehouse/bronze`.
# - **Validation:** every sub-step prints row counts and data quality context before moving on to Silver

# ### 2.1 MySQL dimensions (incremental JDBC)
# - **Objective:** extract `dim_customers` and `dim_date` from Azure MySQL (simulated locally) while honoring incremental change tracking.

# In[7]:


def ingest_mysql_table(table_name: str, incremental_column: str):
    target_path = BRONZE_DIR / table_name
    watermark_val = mysql_watermarks.get(table_name)
    if watermark_val is None:
        db_table = table_name
    else:
        comparator = f"'{watermark_val}'" if isinstance(watermark_val, str) and not watermark_val.isdigit() else watermark_val
        db_table = f"(SELECT * FROM {table_name} WHERE {incremental_column} > {comparator}) AS delta_{table_name}"

    try:
        df = (
            spark.read.format('jdbc')
            .option('url', MYSQL_JDBC_URL)
            .option('dbtable', db_table)
            .option('user', MYSQL_USER)
            .option('password', MYSQL_PASSWORD)
            .option('driver', 'com.mysql.cj.jdbc.Driver')
            .load()
            .withColumn('bronze_loaded_at', F.current_timestamp())
            .withColumn('source_table', F.lit(table_name))
        )
        row_count = df.count()
        if row_count == 0 and target_path.exists():
            print(f'No new rows for {table_name}; reusing existing Bronze Delta.')
            return spark.read.format('delta').load(str(target_path))

        mode = 'append' if watermark_val else 'overwrite'
        df.write.format('delta').mode(mode).option('mergeSchema','true').save(str(target_path))
        newest_val = df.agg(F.max(F.col(incremental_column))).collect()[0][0]
        if isinstance(newest_val, (datetime, date)):
            newest_serializable = newest_val.isoformat()
        else:
            newest_serializable = newest_val
        mysql_watermarks[table_name] = newest_serializable
        persist_watermarks(mysql_watermarks)
        print(f'MySQL → bronze/{table_name}: {row_count} rows (mode={mode}, watermark={newest_serializable})')
        return spark.read.format('delta').load(str(target_path))
    except Exception as exc:
        print(f'WARNING: JDBC load for {table_name} failed ({exc}). Using cached Bronze copy if available.')
        if target_path.exists():
            return spark.read.format('delta').load(str(target_path))
        raise

MYSQL_TABLE_CONFIGS = {
    'dim_customers': os.environ.get('DIM_CUSTOMERS_INCREMENTAL', 'customer_key'),
    'dim_date': os.environ.get('DIM_DATE_INCREMENTAL', 'date_key'),
}
fact_table_name = os.environ.get('FACT_SALES_ORDERS_TABLE', 'fact_sales_orders')
load_fact_table = os.environ.get('LOAD_FACT_SALES_ORDERS', '1') not in ('0','false','False','FALSE')
if load_fact_table:
    if fact_table_name in mysql_available_tables:
        MYSQL_TABLE_CONFIGS[fact_table_name] = os.environ.get('FACT_SALES_ORDERS_INCREMENTAL', 'SalesOrderID')
    else:
        print(f"Skipping {fact_table_name} load because the table was not found in MySQL (available tables include: {mysql_available_tables[:5]})")

bronze_mysql_tables = {}
for table_name, incremental_column in MYSQL_TABLE_CONFIGS.items():
    bronze_mysql_tables[table_name] = ingest_mysql_table(table_name, incremental_column)
    print(table_name, 'rows:', bronze_mysql_tables[table_name].count())

bronze_dims = {k: v for k, v in bronze_mysql_tables.items() if k.startswith('dim_')}
bronze_fact_sales = bronze_mysql_tables.get(fact_table_name)


# #### MySQL fact_sales_orders capture
# - **Objective:** land the AdventureWorks `fact_sales_orders` table in Bronze so the project demonstrates relational fact sourcing in addition to dimensions

# In[8]:


if bronze_fact_sales is None:
    print(f"{fact_table_name} not available; confirm table name and credentials or disable LOAD_FACT_SALES_ORDERS.")
else:
    print(f"{fact_table_name} schema:")
    bronze_fact_sales.printSchema()
    sample_cols = [c for c in ['SalesOrderID','CustomerKey','OrderDate','DueDate','TotalDue'] if c in bronze_fact_sales.columns]
    if not sample_cols:
        sample_cols = bronze_fact_sales.columns[:5]
    bronze_fact_sales.select(*sample_cols).show(5, truncate=False)


# ### 2.2 File dimension (CSV → Delta)
# - **Objective:** satisfy the third data-source requirement by ingesting curated CSV product data stored on DBFS-equivalent storage.
# - **Inputs:** Explicit schema for `dim_products.csv` under `data/files/` to avoid schema drift.

# In[9]:


product_schema = T.StructType([
    T.StructField('product_key', T.IntegerType(), True),
    T.StructField('product_id', T.IntegerType(), True),
    T.StructField('product_name', T.StringType(), True),
    T.StructField('product_number', T.StringType(), True),
    T.StructField('product_category', T.StringType(), True),
    T.StructField('product_subcategory', T.StringType(), True),
    T.StructField('product_model', T.StringType(), True),
    T.StructField('sell_start_date', T.StringType(), True),
])

products_csv = DATA_DIR / 'files' / 'dim_products.csv'
if not products_csv.exists():
    raise FileNotFoundError(products_csv)

bronze_products = (
    spark.read.format('csv')
    .option('header', True)
    .schema(product_schema)
    .load(str(products_csv))
    .withColumn('bronze_loaded_at', F.current_timestamp())
    .withColumn('source_path', F.lit(str(products_csv)))
)

products_target = BRONZE_DIR / 'dim_products_file'
bronze_products.write.format('delta').mode('overwrite').save(str(products_target))
print('File → bronze/dim_products_file rows:', bronze_products.count())


# ### 2.3 MongoDB Atlas dimension
# - **Objective:** use the Mongo Spark connector to land nested `web_events` documents that describe site pages + event types
# - **Inputs:** MongoDB Atlas URI + collection name plus deduplication window definition
# - **Outputs:** Bronze Delta table with surrogate `event_page_key`, uppercase matching column, and ingestion timestamp
# - **Validation:** `.dropna`, `.dropDuplicates`, and final row count confirm only meaningful distinct page/type combos survive

# In[10]:


mongo_raw = (
    spark.read.format('mongodb')
    .option('spark.mongodb.read.connection.uri', MONGO_URI)
    .option('spark.mongodb.read.database', MONGO_DB)
    .option('spark.mongodb.read.collection', 'web_events')
    .load()
)

window = Window.orderBy(F.upper(F.col('page')), F.col('event_type'))
bronze_event_pages = (
    mongo_raw.select('_id','event_type','page')
    .dropna(subset=['page','event_type'])
    .withColumn('page_upper', F.upper('page'))
    .dropDuplicates(['page_upper','event_type'])
    .withColumn('event_page_key', F.row_number().over(window))
    .withColumn('bronze_loaded_at', F.current_timestamp())
)

bronze_event_pages_path = BRONZE_DIR / 'dim_event_page_mongo'
bronze_event_pages.write.format('delta').mode('overwrite').save(str(bronze_event_pages_path))
print('Mongo → bronze/dim_event_page_mongo rows:', bronze_event_pages.count())


# ### 2.4 Streaming fact prep (split JSON into 3 batches)
# - **Objective:** simulate Auto Loader micro-batches by slicing a master JSON payload into three files that will be dropped into the landing folder sequentially.

# In[11]:


for folder in [STREAM_HOLD_DIR, STREAM_LANDING_DIR, STREAM_PROCESSED_DIR]:
    folder.mkdir(parents=True, exist_ok=True)
    for file in folder.glob('*.json'):
        file.unlink()

with open(WEB_EVENTS_MASTER) as f:
    events_payload = json.load(f)

batch_count = 3
chunk_size = math.ceil(len(events_payload)/batch_count)
for idx in range(batch_count):
    batch_rows = events_payload[idx*chunk_size:(idx+1)*chunk_size]
    batch_path = STREAM_HOLD_DIR / f'batch{idx+1}.json'
    with batch_path.open('w') as handle:
        for row in batch_rows:
            handle.write(json.dumps(row) + '\n')
    print(batch_path.name, 'rows:', len(batch_rows))

print('Hold directory ready:', sorted(p.name for p in STREAM_HOLD_DIR.glob('*.json')))
print('Landing directory cleared:', list(STREAM_LANDING_DIR.glob('*.json')))


# ### 2.5 Structured Streaming ingestion (3 sequential triggers)
# - **Objective:** mimic Databricks Auto Loader (`cloudFiles`) behavior locally by copying one batch at a time into the landing directory and running an `availableNow` stream trigger
# - **Inputs:** `hold/batch*.json` files, predefined schema, Delta checkpoint + target folders under Bronze
# - **Outputs:** Append-only Delta fact table plus a micro-batch audit dataframe 
# - **Validation:** Structured Streaming history + row counts prove exactly three micro-batches landed

# In[16]:


stream_schema = T.StructType([
    T.StructField('customer_id', T.IntegerType(), True),
    T.StructField('event_type', T.StringType(), True),
    T.StructField('event_time', T.StringType(), True),
    T.StructField('page', T.StringType(), True),
])

bronze_stream_path = BRONZE_DIR / 'fact_web_events_stream'
stream_checkpoint = BRONZE_DIR / '_chk_fact_web_events'
for path in [bronze_stream_path, stream_checkpoint]:
    if path.exists():
        shutil.rmtree(path)

microbatch_log = []

for batch_file in sorted(STREAM_HOLD_DIR.glob('batch*.json')):
    landing_file = STREAM_LANDING_DIR / batch_file.name
    shutil.copy2(batch_file, landing_file)

    stream_df = spark.readStream.schema(stream_schema).json(str(STREAM_LANDING_DIR))
    query = (
        stream_df.writeStream
        .format('delta')
        .option('checkpointLocation', str(stream_checkpoint))
        .outputMode('append')
        .trigger(availableNow=True)
        .start(str(bronze_stream_path))
    )
    query.awaitTermination()

    total_rows = delta_row_count(bronze_stream_path)
    history_row = spark.sql(f"DESCRIBE HISTORY delta.`{bronze_stream_path}` LIMIT 1").collect()[0]
    metrics = history_row['operationMetrics']
    if isinstance(metrics, str):
        try:
            metrics = json.loads(metrics)
        except json.JSONDecodeError:
            metrics = {'raw': metrics}

    microbatch_log.append({
        'batch_file': batch_file.name,
        'landing_rows': sum(1 for _ in open(batch_file)),
        'delta_total_rows': total_rows,
        'operationMetrics': metrics,
    })

    shutil.move(str(landing_file), STREAM_PROCESSED_DIR / batch_file.name)

spark.createDataFrame(microbatch_log).show(truncate=False)
print('Bronze streaming fact rows:', delta_row_count(bronze_stream_path))


# ## 3. Silver layer – conform + join
# - **Objective:** standardize dimension attributes, create surrogate keys, and join the streaming fact to all four dimensions before promoting to Gold
# - **Inputs:** Bronze Delta tables
# - **Outputs:** Enriched Silver fact table with surrogate keys + timestamps stored at `silver/fact_web_events_enriched`
# - **Validation:** `fact_joined.show()` plus downstream `Silver validation` cell confirm

# In[17]:


bronze_events = spark.read.format('delta').load(str(bronze_stream_path))
dim_customers = bronze_dims['dim_customers'].select('customer_key','customer_id','Sales_Territory')
dim_date = bronze_dims['dim_date'].select(F.col('date_key').alias('event_date_key'), F.col('full_date').alias('event_date'))
dim_products = spark.read.format('delta').load(str(products_target))
dim_products_clean = (
    dim_products
    .withColumn('page_upper', F.upper('product_name'))
    .select('product_key','product_id','product_name','page_upper','product_category','product_subcategory')
)
dim_event_pages = spark.read.format('delta').load(str(bronze_event_pages_path))
dim_event_pages_clean = (
    dim_event_pages
    .withColumn('page_upper', F.upper('page'))
    .select('event_page_key','event_type',F.col('page').alias('event_page_name'),'page_upper')
)

fact_clean = (
    bronze_events
    .withColumn('event_timestamp', F.to_timestamp('event_time'))
    .withColumn('event_date_key', F.date_format('event_timestamp','yyyyMMdd').cast('int'))
    .withColumn('page_upper', F.upper('page'))
    .withColumn('fact_web_event_key', F.monotonically_increasing_id())
)

fact_joined = (
    fact_clean
    .join(dim_customers, on='customer_id', how='left')
    .join(dim_products_clean, on='page_upper', how='left')
    .join(dim_event_pages_clean, on=['page_upper','event_type'], how='left')
    .join(dim_date, on='event_date_key', how='left')
    .withColumn('silver_loaded_at', F.current_timestamp())
)

silver_path = SILVER_DIR / 'fact_web_events_enriched'
fact_joined.write.format('delta').mode('overwrite').save(str(silver_path))
print('Silver fact rows:', fact_joined.count())
fact_joined.select('fact_web_event_key',
                   'event_timestamp',
                   'customer_key',
                   'product_key',
                   'event_page_key',
                   'event_type','page').show(10, truncate=False)


# ### Silver validation
# - **Objective:** enforce the rubric requirement of proving row-count parity and surrogate key coverage before publishing Gold tables
# - **Inputs:** Silver fact Delta table 
# - **Outputs:** Console metrics (Bronze vs Silver counts, null counts by key) 
# - **Validation:** reviewers can see missing-key counts (should be zero) and distribution sanity checks right in the notebook screenshots

# In[18]:


silver_df = spark.read.format('delta').load(str(silver_path))
print('Bronze fact rows:', bronze_events.count())
print('Silver fact rows:', silver_df.count())
summarize_missing_keys(silver_df, ['customer_key','product_key','event_page_key','event_date_key'])

silver_df.groupBy('Sales_Territory','event_type').count().orderBy(F.desc('count')).show(10, truncate=False)


# ## 4. Gold layer – consumer-ready tables
# - **Objective:** publish a dimensional lakehouse ready for BI by copying curated dimensions + derived facts into Gold Delta tables.
# - **Inputs:** Silver fact dataframe plus cleaned dimension dataframes reused from the prior step.
# - **Outputs:** Gold tables for customers, products, event pages, daily funnel metrics, product interest, and customer engagement.
# - **Validation:** row counts for every Gold table plus file-path logs prove data is persisted and ready for downstream SQL/visualizations.

# In[19]:


gold_dims = {
    'dim_customers_gold': dim_customers.dropDuplicates(['customer_key']),
    'dim_event_page_gold': dim_event_pages_clean.dropDuplicates(['event_page_key']),
    'dim_products_gold': dim_products_clean.dropDuplicates(['product_key'])
}

for name, df in gold_dims.items():
    path = GOLD_DIR / name
    df.write.format('delta').mode('overwrite').save(str(path))
    print(f'Gold dimension {name}:', df.count(), 'rows')

fact_daily = (
    silver_df
    .groupBy('event_date_key','event_date','Sales_Territory','event_type')
    .agg(F.count('*').alias('events'), F.countDistinct('customer_key').alias('unique_customers'))
)

fact_customer = (
    silver_df
    .groupBy('customer_key','Sales_Territory')
    .agg(
        F.count('*').alias('event_count'),
        F.countDistinct('event_type').alias('touchpoint_types'),
        F.countDistinct('product_key').alias('products_viewed'),
        F.max('event_timestamp').alias('last_event_ts')
    )
)

fact_product = (
    silver_df
    .groupBy('product_key','product_name','event_type')
    .agg(F.count('*').alias('events'))
)

fact_daily_path = GOLD_DIR / 'fact_web_events_daily'
fact_customer_path = GOLD_DIR / 'fact_customer_engagement'
fact_product_path = GOLD_DIR / 'fact_product_interest'

for df, path in [
    (fact_daily, fact_daily_path),
    (fact_customer, fact_customer_path),
    (fact_product, fact_product_path)
]:
    df.write.format('delta').mode('overwrite').save(str(path))
    print('Gold fact', path.name, 'rows:', df.count())


# ### 4B. Business value queries
# - **Objective:** demonstrate stakeholder-facing insights (conversion funnel, top pages, high-value customers) straight from the Gold layer
# - **Inputs:** Gold fact tables created above plus Spark SQL/DataFrame API
# - **Outputs:** Three example analyses that can be copied into Databricks SQL or Power BI for visualization.

# In[20]:


print('Checkout vs Add-to-Cart funnel:')
(
    spark.read.format('delta').load(str(fact_daily_path))
    .filter(F.col('event_type').isin('Checkout','Add to Cart'))
    .orderBy('event_date','event_type')
    .show(20, truncate=False)
)

print('Top pages by engagement:')
(
    spark.read.format('delta').load(str(fact_product_path))
    .orderBy(F.desc('events'))
    .show(20, truncate=False)
)

print('High-value customers:')
(
    spark.read.format('delta').load(str(fact_customer_path))
    .orderBy(F.desc('event_count'))
    .show(20, truncate=False)
)


# ## 5. Business value realized
# - Checkout vs add-to-cart trend proves whether marketing pushes convert
# - Product interest fact highlights SKUs attracting the most engagement
# - Customer engagement fact surfaces high-touch customers + last touch timestamp
# - Streaming audit + surrogate key validation document data quality before BI consumption
