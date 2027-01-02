"""Exercise installed imports in a fresh process without optional platforms."""

import importlib.metadata
import subprocess
import sys

import lakehouse_framework


def test_distribution_version_matches_single_source():
    assert lakehouse_framework.__version__ == "0.2.0.dev8"
    assert importlib.metadata.version("lakehouse-framework") == lakehouse_framework.__version__


def test_imports_without_spark_cloud_or_network(tmp_path):
    script = """
import importlib.abc
import socket
import sys

class BlockPlatformImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pyspark', 'databricks', 'boto3', 'azure', 'google'}:
            raise AssertionError('Unexpected platform dependency: ' + fullname)

def no_network(*args, **kwargs):
    raise AssertionError('Unexpected network access')

sys.meta_path.insert(0, BlockPlatformImports())
socket.socket = no_network
from lakehouse_framework.common import ExecutionContext, generate_run_id, normalize_column_name
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.constants import FileFormat
from lakehouse_framework.common.validators import validate_source_path
import lakehouse_framework.config
import lakehouse_framework.documents
import lakehouse_framework.geospatial
import lakehouse_framework.ingestion
import lakehouse_framework.monitoring
import lakehouse_framework.profiling
import lakehouse_framework.quality
import lakehouse_framework.transformations
assert normalize_column_name('Record ID') == 'record_id'
assert ExecutionContext('pipeline', 'component').to_dict()['environment'] == 'dev'
assert validate_source_path('s3://bucket/file.csv') == 's3://bucket/file.csv'
assert generate_run_id()
assert FileFormat.CSV == 'csv'
print('Independent imports passed')
"""
    result = subprocess.run(
        [sys.executable, "-I", "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "Independent imports passed" in result.stdout
