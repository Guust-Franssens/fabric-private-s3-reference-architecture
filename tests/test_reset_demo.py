"""Exercise reset boundaries using a disposable in-memory S3 adapter."""

import copy

import pytest

from scripts import reset_demo

BUCKET = "inventory-test-store"
PART = "part-00000-00000000-0000-4000-8000-000000000001-c000.snappy.parquet"
LOG = "_delta_log/00000000000000000000.json"


class FakeS3:
    """Only implement operations the real reset helper is allowed to perform."""

    def __init__(self, objects: dict[str, int] | None = None, versioning: str | None = None) -> None:
        self.objects = dict(objects or {})
        self.versioning = versioning
        self.listed = []
        self.mutations = []

    def get_bucket_versioning(self, *, Bucket: str) -> dict:  # pylint: disable=invalid-name
        """Return the configured bucket versioning state."""
        assert Bucket == BUCKET
        return {"Status": self.versioning} if self.versioning else {}

    def list_objects_v2(self, *, Bucket: str, Prefix: str, MaxKeys: int) -> dict:  # pylint: disable=invalid-name
        """Return a complete listing of precisely the requested layer."""
        assert Bucket == BUCKET and MaxKeys == reset_demo.MAX_KEYS
        self.listed.append(Prefix)
        rows = [{"Key": key, "Size": size} for key, size in self.objects.items() if key.startswith(Prefix)]
        return {"Name": Bucket, "Prefix": Prefix, "Contents": rows, "KeyCount": len(rows), "IsTruncated": False}

    def delete_objects(self, *, Bucket: str, Delete: dict) -> dict:  # pylint: disable=invalid-name
        """Delete only the specifically enumerated objects."""
        assert Bucket == BUCKET and Delete["Quiet"] is False
        keys = [row["Key"] for row in Delete["Objects"]]
        self.mutations.append(("delete", keys))
        for key in keys:
            del self.objects[key]
        return {"ResponseMetadata": {"HTTPStatusCode": 200}, "Deleted": [{"Key": key} for key in keys]}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, IfNoneMatch: str) -> None:  # pylint: disable=invalid-name
        """Create only an absent marker conditionally."""
        assert Bucket == BUCKET and Body == b"" and IfNoneMatch == "*" and Key not in self.objects
        self.mutations.append(("marker", Key))
        self.objects[Key] = 0


def test_plan_never_constructs_an_s3_client(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture) -> None:
    """The default plan must not authenticate, access S3 or modify data."""
    monkeypatch.setattr(reset_demo.boto3, "client", lambda *_args, **_kwargs: pytest.fail("unexpected S3 access"))
    assert reset_demo.main(["--bucket", BUCKET, "--endpoint", "https://s3.example.invalid:9000"]) == 0
    assert "PLAN ONLY" in capsys.readouterr().out


def test_reset_deletes_only_known_layers_and_keeps_staging() -> None:
    """All layers are inspected before deletion; unrelated prefixes are never listed or changed."""
    objects = {
        f"bronze/br_inventory_stock/{LOG}": 300,
        f"bronze/br_inventory_stock/{PART}": 400,
        f"silver/sl_inventory/{LOG}": 200,
        "gold/": 0,
        "staging/input.csv": 20,
        "gold-other/important.csv": 30,
    }
    client = FakeS3(objects)
    assert reset_demo.reset(client, BUCKET) == {"bronze/": 2, "silver/": 1, "gold/": 0}
    assert client.objects == {
        "bronze/": 0,
        "silver/": 0,
        "gold/": 0,
        "staging/input.csv": 20,
        "gold-other/important.csv": 30,
    }
    assert client.listed == ["bronze/", "silver/", "gold/"] * 2


@pytest.mark.parametrize("unknown", ["gold/unexpected.txt", "silver/sl_inventory/another.parquet", "gold/"])
def test_unknown_data_or_nonempty_marker_blocks_all_mutations(unknown: str) -> None:
    """A problem in any layer blocks deletions and marker creation in every layer."""
    objects = {f"bronze/br_inventory_stock/{LOG}": 1, unknown: 9, "staging/input.csv": 3}
    client = FakeS3(objects)
    with pytest.raises(ValueError, match="Unknown"):
        reset_demo.reset(client, BUCKET)
    assert client.objects == objects and not client.mutations


@pytest.mark.parametrize("status", ["Enabled", "Suspended"])
def test_versioned_bucket_is_never_reset(status: str) -> None:
    """Deleting current versions is not equivalent to clearing a versioned bucket."""
    client = FakeS3({f"bronze/br_inventory_stock/{LOG}": 1}, versioning=status)
    with pytest.raises(ValueError, match="versioning"):
        reset_demo.reset(client, BUCKET)
    assert not client.listed and not client.mutations


def test_incomplete_listing_blocks_all_mutations(monkeypatch: pytest.MonkeyPatch) -> None:
    """A malformed or incomplete page is not treated as an empty layer."""
    client = FakeS3({f"bronze/br_inventory_stock/{LOG}": 1})
    original = client.list_objects_v2

    def incomplete(**kwargs: object) -> dict:
        result = original(**kwargs)
        if kwargs["Prefix"] == "gold/":
            result["IsTruncated"] = True
        return result

    monkeypatch.setattr(client, "list_objects_v2", incomplete)
    before = copy.deepcopy(client.objects)
    with pytest.raises(ValueError, match="continuation"):
        reset_demo.reset(client, BUCKET)
    assert client.objects == before and not client.mutations


def test_s3_partial_delete_is_not_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """HTTP 200 with S3 Errors still fails and prevents marker creation."""
    client = FakeS3({f"bronze/br_inventory_stock/{LOG}": 1})
    monkeypatch.setattr(
        client,
        "delete_objects",
        lambda **_kwargs: {
            "ResponseMetadata": {"HTTPStatusCode": 200},
            "Deleted": [],
            "Errors": [{"Code": "AccessDenied"}],
        },
    )
    with pytest.raises(RuntimeError, match="acknowledge"):
        reset_demo.reset(client, BUCKET)
    assert not client.mutations


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://s3.example.invalid",
        "https://user:pass@s3.example.invalid",
        "https://s3.example.invalid/path",
        "https://s3.example.invalid?token=x",
        "https://s3.example.invalid:99999",
    ],
)
def test_rejects_unsafe_endpoint_without_access(endpoint: str) -> None:
    """Only unambiguous HTTPS hostnames with no URL credentials or paths are accepted."""
    with pytest.raises(ValueError):
        reset_demo.validate_target(BUCKET, endpoint, "us-east-1")
