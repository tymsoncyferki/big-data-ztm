"""HDFS model registry. All versions are immutable; active.json is the switch.

For a production registry, replace the active.json writer with an atomic
versioned metadata transaction. The reader caches the last successfully loaded
model across micro-batches, including a temporary pointer-read failure.
"""
from __future__ import annotations

import json
import logging
import os

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from ml_common import read_text

LOG = logging.getLogger("ztm-model-registry")
MODEL_ROOT = os.getenv("MODEL_ROOT", "hdfs://namenode:8020/data/models/delay_prediction").rstrip("/")


def version_dir(version: str) -> str:
    return f"{MODEL_ROOT}/versions/{version}"


def active_metadata(spark: SparkSession) -> dict | None:
    data = read_text(spark, f"{MODEL_ROOT}/active.json")
    if not data:
        return None
    metadata = json.loads(data)
    if not metadata.get("version") or not metadata.get("mode"):
        raise ValueError("Invalid model pointer (missing version or mode)")
    return metadata


class ActiveModel:
    """Lazy, version-aware loader for foreachBatch (executed on Spark driver)."""

    def __init__(self):
        self.version = None
        self.model = None
        self.metadata = None

    def get(self, spark: SparkSession):
        try:
            pointer = active_metadata(spark)
            if pointer is None:
                return self.model, self.metadata
            version = pointer["version"]
            if version != self.version:
                location = f"{version_dir(version)}/pipeline"
                loaded = PipelineModel.load(location)
                # Only activate the cache once a full replacement has been loaded.
                self.model, self.metadata, self.version = loaded, pointer, version
                LOG.info("Loaded active model %s (%s)", version, pointer["mode"])
            return self.model, self.metadata
        except Exception:
            if self.model is not None:
                LOG.exception("Active model cannot be updated; using cached model %s", self.version)
                return self.model, self.metadata
            raise
