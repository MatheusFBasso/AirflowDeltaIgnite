from brewery.utils.paths import raw_bronze as bronze_path_raw_data
from common.paths import table_path
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.functions import lit, col, when, concat, trim, lower, initcap, regexp_replace
from pyspark.sql.types import StringType, StructType, StructField, DateType, DoubleType
from datetime import datetime
from delta.tables import DeltaTable
from brewery.utils.logo import spark_logo, brewery_logo
from common.utils import Now, delta_logos
from common.DeltaSpark import DeltaSpark


class Silver(Now):

    _SHOW_LOG = True
    _START_TIME = datetime.now()
    _SCHEMA_RAW_DATA = StructType([
        StructField('id',             StringType(), False),
        StructField('name',           StringType(), True),
        StructField('brewery_type',   StringType(), True),
        StructField('address_1',      StringType(), True),
        StructField('address_2',      StringType(), True),
        StructField('address_3',      StringType(), True),
        StructField('city',           StringType(), True),
        StructField('state_province', StringType(), True),
        StructField('postal_code',    StringType(), True),
        StructField('country',        StringType(), True),
        StructField('longitude',      StringType(), True),
        StructField('latitude',       StringType(), True),
        StructField('phone',          StringType(), True),
        StructField('website_url',    StringType(), True),
        StructField('state',          StringType(), True),
        StructField('street',         StringType(), True),
        StructField('date_ref_carga',   DateType(), False),
    ])

    def __init__(self, spark: SparkSession=None):
        # --------------------------------------------------------------------------------------------------------------
        delta_logos('silver')
        brewery_logo()
        spark_logo()
        # --------------------------------------------------------------------------------------------------------------

        if not spark:
            self.spark: SparkSession = DeltaSpark().initialize()
        else:
            self.spark: SparkSession = spark

    def transform(self, df: SparkDataFrame) -> SparkDataFrame:
        """Validates the primary key and standardizes the raw brewery columns."""
        self.log_message(show=self._SHOW_LOG, message='VALIDANTING PK', start=True)
        # --------------------------------------------------------------------------------------------------------------

        if not df.groupBy('id').count().filter(col('count') > 1).isEmpty():
            raise ValueError('ID IS DUPLICATED')

        # --------------------------------------------------------------------------------------------------------------
        self.log_message(show=self._SHOW_LOG, message='VALIDANTING PK | OK', end=True)
        self.log_message(show=self._SHOW_LOG, message='STARTING DATA TREATMENT', start=True)
        # --------------------------------------------------------------------------------------------------------------

        df = df.withColumn(
            'address',
            concat(
                when(col('address_1').isNull(), '').otherwise(concat(col('address_1'), lit(' | '))),
                when(col('address_2').isNull(), '').otherwise(col('address_2')),
                when(col('address_3').isNull(), '').otherwise(concat(lit(' | '), col('address_3'))),
            )
        ).drop('address_1', 'address_2', 'address_3')

        # --------------------------------------------------------------------------------------------------------------
        df = df.withColumn('brewery_type', lower(trim(col('brewery_type'))))\
               .withColumn('city',
                           regexp_replace(
                               regexp_replace(
                                   regexp_replace(
                                       trim(initcap(col('city'))), ' ', '<>'),
                                   '><', ''),
                               '<>', ' '))\
               .withColumn('country',
                           regexp_replace(
                               regexp_replace(
                                   regexp_replace(
                                       trim(initcap(col('country'))), ' ', '<>'),
                                   '><', ''),
                               '<>', ' '))\
               .withColumn('name',
                           regexp_replace(
                               regexp_replace(
                                   regexp_replace(
                                       trim(initcap(col('name'))), ' ', '<>'),
                                   '><', ''),
                               '<>', ' '))\
               .withColumn('state',
                           regexp_replace(
                               regexp_replace(
                                   regexp_replace(
                                       trim(
                                           initcap(col('state'))), ' ', '<>'),
                                   '><', ''),
                               '<>', ' '))\
               .withColumn('state_province',
                           regexp_replace(
                               regexp_replace(
                                   regexp_replace(
                                       trim(initcap(col('state_province'))), ' ', '<>'),
                                   '><', ''),
                               '<>', ' '))\
               .withColumn('street',
                           regexp_replace(
                               regexp_replace(
                                   regexp_replace(
                                       trim(initcap(col('street'))), ' ', '<>'),
                                   '><', ''),
                               '<>', ' '))\
               .withColumn('latitude',
                           regexp_replace('latitude', ',', '.').cast(DoubleType())) \
               .withColumn('longitude',
                           regexp_replace('longitude', ',', '.').cast(DoubleType())) \
               .withColumn('latitude',
                           when((col('latitude') > 90) | (col('latitude') < -90), 0.0
                                ).otherwise(col('latitude'))) \
               .withColumn('longitude',
                           when((col('longitude') > 180) | (col('longitude') < -180), 0.0
                                ).otherwise(col('longitude'))) \
               .withColumn('latitude', col('latitude').cast(DoubleType())) \
               .withColumn('longitude', col('longitude').cast(DoubleType()))
        # --------------------------------------------------------------------------------------------------------------

        # THOUGH AN INITIAL ANALYSIS THE COLUMN "state_province" IS THE SAME AS THE COLUMN "state", SO WE CAN DROP IT
        df = df.drop('state_province')

        # --------------------------------------------------------------------------------------------------------------
        self.log_message(show=self._SHOW_LOG, message='DATA TREATMENT | OK', end=True)
        return df

    def execute(self):

        self.log_message(show=self._SHOW_LOG,
                         message='STARTING', start=True, end=True, sep='=')

        self.log_message(show=self._SHOW_LOG, message='READING RAW FILES', start=True)
        # --------------------------------------------------------------------------------------------------------------

        df = self.spark.read.schema(self._SCHEMA_RAW_DATA).json(bronze_path_raw_data, multiLine=True)

        # --------------------------------------------------------------------------------------------------------------
        self.log_message(show=self._SHOW_LOG, message='READING RAW FILES | OK', end=True)
        df = self.transform(df)

        # --------------------------------------------------------------------------------------------------------------
        lit_date = datetime.strptime(Now().now(), "%Y-%m-%d %H:%M:%S").strftime('%Y-%m-%d')
        df = df.withColumn("date_ref_carga", lit(lit_date).cast(DateType()))
        # --------------------------------------------------------------------------------------------------------------

        if df.count() > 0:
            self.log_message(show=self._SHOW_LOG, message='SAVING DAILY TABLE', start=True)
            # replace only today's partition, so several runs on the same day don't duplicate rows
            writer = df.write.format('delta').partitionBy('date_ref_carga')
            if DeltaTable.isDeltaTable(self.spark, table_path('silver', 'brewery_daily')):
                writer = writer.mode('overwrite').option('replaceWhere', f"date_ref_carga = '{lit_date}'")
            else:
                writer = writer.mode('append')
            writer.save(table_path('silver', 'brewery_daily'))
            self.log_message(show=self._SHOW_LOG, message='SAVING DAILY TABLE | OK', end=True)
        # --------------------------------------------------------------------------------------------------------------
            if not DeltaTable.isDeltaTable(self.spark, table_path('silver', 'brewery')):
                self.log_message(show=self._SHOW_LOG, message='SAVING BREWERY TABLE | FIRST EXECUTION', start=True)
                df.write \
                    .format('delta') \
                    .mode('append') \
                    .option("overwriteSchema", "True") \
                    .partitionBy('date_ref_carga') \
                    .save(table_path('silver', 'brewery'))
                self.log_message(show=self._SHOW_LOG, message='SAVING BREWERY TABLE | FIRST EXECUTION | OK',
                                 end=True)

            else:

                self.log_message(show=self._SHOW_LOG, message='UPSERT BREWERY TABLE', start=True)
                # only rows that changed are rewritten; unchanged rows keep their date_ref_carga
                cols = [c for c in df.columns if c != 'id']
                changed = ' OR '.join(f'NOT (as_is.{c} <=> as_now.{c})' for c in cols if c != 'date_ref_carga')
                (DeltaTable.forPath(sparkSession=self.spark, path=table_path('silver', 'brewery'))
                    .alias('as_is')
                    .merge(df.alias('as_now'), 'as_is.id = as_now.id')
                    .whenMatchedUpdate(condition=changed, set={c: f'as_now.{c}' for c in cols})
                    .whenNotMatchedInsert(values={c: f'as_now.{c}' for c in df.columns})
                    .execute())

                self.log_message(show=self._SHOW_LOG, message='UPSERT BREWERY TABLE | OK', end=True)

        self.spark.stop()