# streaming/bigquery_writer.py
# يكتب Spark DataFrames إما محليًا Parquet أو على BigQuery حسب WAREHOUSE_MODE

import logging
import os

from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


class BigQueryWriter:
    def __init__(self):
        self.project = os.getenv("GCP_PROJECT_ID", "pharmacy-stock-497016")
        self.dataset = os.getenv("BQ_DATASET_RAW", "pharmacy_raw")
        self.tmp_bucket = os.getenv("BQ_TEMP_BUCKET") or os.getenv("GCS_TEMP_BUCKET")

        # local أو bigquery
        self.mode = os.getenv("WAREHOUSE_MODE", "bigquery").lower()

        # داخل Spark container
        self.local_base_path = os.getenv("LOCAL_WAREHOUSE_PATH", "/app/data_lake/raw")

    def _table_ref(self, table: str) -> str:
        return f"{self.project}.{self.dataset}.{table}"

    def write(self, df: DataFrame, table: str, mode: str = "append"):
        count = df.count()

        if count == 0:
            logger.info(f"No rows to write for [{table}]")
            return

        if self.mode == "local":
            self._write_local(df, table, mode)
        else:
            self._write_bigquery(df, table, mode)

    def _write_local(self, df: DataFrame, table: str, mode: str = "append"):
        output_path = f"{self.local_base_path}/{table}"

        (
            df.write
            .format("parquet")
            .mode(mode)
            .save(output_path)
        )

        logger.info(f"Written {df.count()} rows locally → {output_path}")
        print(f"Local write success [{table}] -> {output_path}")

    def _write_bigquery(self, df: DataFrame, table: str, mode: str = "append"):
        if not self.tmp_bucket:
            raise ValueError(
                "Missing BQ_TEMP_BUCKET or GCS_TEMP_BUCKET. "
                "Use WAREHOUSE_MODE=local if GCP billing is not enabled."
            )

        (
            df.write
            .format("bigquery")
            .option("table", self._table_ref(table))
            .option("temporaryGcsBucket", self.tmp_bucket)
            .option("writeMethod", "indirect")
            .mode(mode)
            .save()
        )

        logger.info(f"Written {df.count()} rows → {self._table_ref(table)}")