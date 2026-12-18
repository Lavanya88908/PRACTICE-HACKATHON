"""Binary object adapters. Paths use logical container names and forward slashes."""
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


class LocalStorage:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def path(self, name):
        path = (self.root / name).resolve()
        if not path.is_relative_to(self.root):
            raise ValueError("Outside storage root")
        return path

    def read(self, name):
        return self.path(name).read_bytes()

    def write(self, name, data):
        dest = self.path(name)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=dest.parent, delete=False) as tmp:
            tmp.write(data)
        Path(tmp.name).replace(dest)

    def list(self, prefix):
        return sorted(p.relative_to(self.root).as_posix()
                      for p in self.path(prefix).rglob("*") if p.is_file())

    def delete(self, name):
        self.path(name).unlink(missing_ok=True)


class AzureStorage:
    """ADLS Gen2 via the Blob endpoint. Accept an existing BlobServiceClient."""
    def __init__(self, client=None):
        if client is None:
            from azure.identity import DefaultAzureCredential
            from azure.storage.blob import BlobServiceClient
            account = os.environ["AZURE_STORAGE_ACCOUNT"]
            client = BlobServiceClient(f"https://{account}.blob.core.windows.net",
                                       credential=DefaultAzureCredential())
        self.client = client

    def _resolve(self, name):
        container, path = name.split("/", 1)
        actual = os.getenv(container.upper() + "_CONTAINER", container)
        return self.client.get_container_client(actual), path

    def read(self, name):
        container, path = self._resolve(name)
        return container.download_blob(path).readall()

    def write(self, name, data):
        container, path = self._resolve(name)
        container.upload_blob(path, data, overwrite=True)

    def list(self, prefix):
        container, path = self._resolve(prefix)
        logical = prefix.split("/")[0]
        return sorted(f"{logical}/{b.name}" for b in
                      container.list_blobs(name_starts_with=path.rstrip("/") + "/"))

    def delete(self, name):
        container, path = self._resolve(name)
        container.delete_blob(path)
