from cityflow.storage.s3_adapter import S3StorageAdapter
from orchestration.resources import S3StorageResource


def test_storage_resource_builds_an_adapter_for_its_bucket(monkeypatch):
    # Creating a boto3 client makes no network call, so dummy values are enough.
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-access-key")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret-key")

    adapter = S3StorageResource(bucket="cityflow-test").get_adapter()

    assert isinstance(adapter, S3StorageAdapter)
    assert adapter.bucket == "cityflow-test"


def test_silver_root_is_the_bucket_silver_folder():
    resource = S3StorageResource(bucket="cityflow-test")

    assert resource.silver_root() == "s3://cityflow-test/silver/nyc_tlc/yellow_taxi"
