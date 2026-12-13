import json
import secrets
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path

from app.sqlite_backend import _directory_lock, _write_json

from .docs import encode, valid_text


class OwnerChanged(RuntimeError):
    rebuild_required = True


@dataclass(frozen=True)
class Binding:
    owner: str
    instance_key: str


def owner_fingerprint(identity, instance_key):
    if not identity.source_key or not valid_text(instance_key):
        raise OwnerChanged
    return sha256(
        encode([identity.source_key, identity.navidrome_url, identity.navidrome_user, instance_key])
    ).hexdigest()


class OwnerStore:
    def __init__(self, path):
        self.path = Path(path)

    def read(self):
        if self.path.is_symlink():
            raise OwnerChanged
        return Binding(**json.loads(self.path.read_bytes()))

    def bind(self, identity, instance_key=None):
        with _directory_lock(self.path.parent, exclusive=True):
            if self.path.is_symlink():
                raise OwnerChanged
            old = self.read() if self.path.exists() else None
            if instance_key is None:
                instance_key = old.instance_key if old else secrets.token_hex(32)
            binding = Binding(owner_fingerprint(identity, instance_key), instance_key)
            if old and old != binding:
                raise OwnerChanged
            if not old:
                _write_json(self.path, asdict(binding))
            return binding
