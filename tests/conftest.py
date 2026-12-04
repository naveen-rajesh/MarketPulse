import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class FakeS3:
    """Just enough of the boto3 S3 client for the event store."""

    def __init__(self, page_size: int = 3):
        self.objects: dict[tuple[str, str], bytes] = {}
        self.page_size = page_size  # small on purpose so pagination gets exercised

    def put_object(self, Bucket, Key, Body, **_):
        self.objects[(Bucket, Key)] = Body

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        keys = sorted(k for b, k in self.objects if b == Bucket and k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        page = keys[start:start + self.page_size]
        out = {"Contents": [{"Key": k} for k in page]}
        if start + self.page_size < len(keys):
            out.update(IsTruncated=True, NextContinuationToken=str(start + self.page_size))
        return out
