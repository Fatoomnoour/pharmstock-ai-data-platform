import logging

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

logger = logging.getLogger(__name__)


class BigQueryRunOperator(BaseOperator):

    @apply_defaults
    def __init__(self, query, project_id, **kwargs):
        super().__init__(**kwargs)
        self.query = query
        self.project_id = project_id

    def execute(self, context):

        logger.info(f"Running BQ query on {self.project_id}")
        logger.info(f"Query: {self.query[:100]}...")

        try:
            from google.cloud import bigquery

            client = bigquery.Client(project=self.project_id)
            job = client.query(self.query)
            job.result()

            logger.info("BQ query completed OK")

        except Exception as e:
            logger.error(f"BQ error: {e}")
            raise
