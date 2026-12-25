"""私有 v5 目录代次库的 SQLite 表结构定义与校验逻辑。

每次全量或增量发布都在独立代次库上构建，不迁移也不修改 Navidrome 源库；
通过 application_id + user_version=5 识别合法库文件，防止误打开无关 SQLite 文件。
"""

from app.index_db import INDEX_DB_APPLICATION_ID

CATALOG_SCHEMA_VERSION = 5
MAX_FORMS_PER_NAME = 12
MAX_FORM_LENGTH = 64
MAX_DELETE_KEYS = 32
NORMALIZER_VERSION = "nfkc-2"
ROLE_MAIN = "main"
ROLE_FEATURED = "featured"
ROLE_ALBUM_ARTIST = "album-artist"
ROLE_WRITER = "writer"
ROLE_UNKNOWN = "unknown"
ROLES = frozenset((ROLE_MAIN, ROLE_FEATURED, ROLE_ALBUM_ARTIST, ROLE_WRITER, ROLE_UNKNOWN))


class CatalogSchemaError(RuntimeError):
    """目标文件不是完整的私有 v5 目录库（版本、标识或必需表缺失）。"""

SCHEMA = f"""
PRAGMA application_id={INDEX_DB_APPLICATION_ID};
PRAGMA user_version={CATALOG_SCHEMA_VERSION};
CREATE TABLE generation_identity (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), index_identity TEXT NOT NULL,
 source_identity TEXT NOT NULL, generation_id TEXT NOT NULL
) STRICT;
CREATE TABLE catalog_entity (
 pk INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('song','album','artist')),
 upstream_id TEXT NOT NULL CHECK(length(upstream_id)>0),
 name TEXT NOT NULL CHECK(length(trim(name))>0), missing INTEGER NOT NULL,
 source_version INTEGER NOT NULL, album_id TEXT, disc_number INTEGER,
 track_number INTEGER, year INTEGER, duration_ms INTEGER, genres TEXT,
 version_tags TEXT, recording_mbid TEXT, isrc TEXT, release_date TEXT,
 album_type TEXT, release_group_mbid TEXT, total_tracks INTEGER, completeness TEXT,
 sort_name TEXT, mbid TEXT, UNIQUE(kind,upstream_id)
) STRICT;
CREATE INDEX entity_name ON catalog_entity(name COLLATE NOCASE);
CREATE INDEX entity_album ON catalog_entity(album_id,kind,pk);
CREATE TABLE direct_library (
 entity_pk INTEGER NOT NULL REFERENCES catalog_entity(pk), library_id INTEGER NOT NULL,
 PRIMARY KEY(entity_pk,library_id)
) WITHOUT ROWID;
CREATE TABLE entity_library (
 entity_pk INTEGER NOT NULL REFERENCES catalog_entity(pk), library_id INTEGER NOT NULL,
 PRIMARY KEY(entity_pk,library_id)
) WITHOUT ROWID;
CREATE INDEX library_entity ON entity_library(library_id,entity_pk);
CREATE TABLE song_album (
 song_pk INTEGER NOT NULL REFERENCES catalog_entity(pk),
 album_pk INTEGER NOT NULL REFERENCES catalog_entity(pk), library_id INTEGER NOT NULL,
 PRIMARY KEY(song_pk,album_pk,library_id)
) WITHOUT ROWID;
CREATE INDEX album_songs ON song_album(album_pk,library_id,song_pk);
CREATE TABLE artist_edge (
 artist_pk INTEGER NOT NULL REFERENCES catalog_entity(pk),
 entity_pk INTEGER NOT NULL REFERENCES catalog_entity(pk), role TEXT NOT NULL,
 library_id INTEGER NOT NULL, PRIMARY KEY(artist_pk,entity_pk,role,library_id)
) WITHOUT ROWID;
CREATE INDEX entity_artists ON artist_edge(entity_pk,role,library_id,artist_pk);
CREATE TABLE pending_edge (
 artist_id TEXT NOT NULL, entity_kind TEXT NOT NULL, entity_id TEXT NOT NULL,
 role TEXT NOT NULL, library_id INTEGER NOT NULL,
 PRIMARY KEY(artist_id,entity_kind,entity_id,role,library_id)
) WITHOUT ROWID;
CREATE INDEX pending_entity ON pending_edge(entity_kind,entity_id);
CREATE TABLE lexeme (pk INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE);
CREATE TABLE lexeme_form (
 pk INTEGER PRIMARY KEY, lexeme_id INTEGER NOT NULL REFERENCES lexeme(pk),
 form_type TEXT NOT NULL, form TEXT NOT NULL CHECK(length(form)<=64),
 UNIQUE(lexeme_id,form)
);
CREATE INDEX form_seek ON lexeme_form(form_type,form,lexeme_id);
CREATE TABLE entity_lexeme (
 entity_pk INTEGER NOT NULL REFERENCES catalog_entity(pk),
 lexeme_id INTEGER NOT NULL REFERENCES lexeme(pk), PRIMARY KEY(entity_pk,lexeme_id)
) WITHOUT ROWID;
CREATE INDEX lexeme_entities ON entity_lexeme(lexeme_id,entity_pk);
CREATE TABLE lexeme_stat (
 lexeme_id INTEGER PRIMARY KEY REFERENCES lexeme(pk),
 document_frequency INTEGER NOT NULL, posting_count INTEGER NOT NULL
) STRICT;
CREATE TABLE posting_stat (
 term TEXT PRIMARY KEY, document_frequency INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE build_state (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), proof TEXT NOT NULL
) STRICT;
CREATE TABLE short_posting (
 token TEXT NOT NULL, lexeme_id INTEGER NOT NULL REFERENCES lexeme(pk),
 PRIMARY KEY(token,lexeme_id)
) WITHOUT ROWID;
CREATE VIRTUAL TABLE lexeme_trigram USING fts5(form,lexeme_id UNINDEXED,tokenize='trigram');
CREATE TABLE typo_key (
 lexeme_id INTEGER NOT NULL REFERENCES lexeme(pk), base_form TEXT NOT NULL,
 delete_key TEXT NOT NULL, PRIMARY KEY(base_form,delete_key,lexeme_id)
) WITHOUT ROWID;
CREATE INDEX typo_seek ON typo_key(delete_key,lexeme_id);
CREATE TABLE alias_target (
 form_id INTEGER NOT NULL REFERENCES lexeme_form(pk), target_kind TEXT NOT NULL,
 target_id TEXT NOT NULL, catalog_version TEXT NOT NULL,
 evidence TEXT NOT NULL DEFAULT 'unique-catalog-name',
 quality TEXT NOT NULL DEFAULT 'reconciled',
 PRIMARY KEY(form_id,target_kind,target_id)
) WITHOUT ROWID;
CREATE TABLE alias_pending (
 kind TEXT NOT NULL, form TEXT NOT NULL, reason TEXT NOT NULL,
 PRIMARY KEY(kind,form)
) WITHOUT ROWID;
CREATE TABLE ingest_checkpoint (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), source_key TEXT NOT NULL,
 source_kind TEXT NOT NULL, library_ids TEXT NOT NULL, schema_fingerprint TEXT NOT NULL,
 normalizer_version TEXT NOT NULL, id_generation INTEGER NOT NULL,
 scan_marker TEXT NOT NULL, checkpoint TEXT NOT NULL, counts TEXT NOT NULL,
 capabilities TEXT NOT NULL, updated_at TEXT NOT NULL
) STRICT;
CREATE TABLE catalog_deletion (
 kind TEXT NOT NULL, entity_id TEXT NOT NULL, epoch INTEGER NOT NULL,
 PRIMARY KEY(kind,entity_id)
) WITHOUT ROWID;
"""


def create_schema(connection):
    """仅允许在空库上初始化 v5 表结构，拒绝覆写已有数据的文件。"""
    if connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
        raise CatalogSchemaError("Refusing to overwrite a nonempty database")
    connection.executescript(SCHEMA)
    validate_schema(connection)


def validate_schema(connection):
    """核对 application_id、user_version 与核心表集合，确保代次库结构完整。"""
    if (connection.execute("PRAGMA application_id").fetchone()[0] != INDEX_DB_APPLICATION_ID
            or connection.execute("PRAGMA user_version").fetchone()[0] != CATALOG_SCHEMA_VERSION):
        raise CatalogSchemaError("Catalog identity or version differs")
    required = {"generation_identity", "catalog_entity", "entity_library", "song_album",
                "artist_edge", "lexeme", "lexeme_form", "entity_lexeme", "short_posting",
                "lexeme_trigram", "typo_key", "alias_target", "ingest_checkpoint",
                "catalog_deletion", "pending_edge", "direct_library", "lexeme_stat", "build_state"}
    tables = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    if not required <= tables:
        raise CatalogSchemaError("Catalog tables are incomplete")
