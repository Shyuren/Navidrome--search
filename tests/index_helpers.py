"""Populate real temporary SQLite indexes without an upstream HTTP server."""

from app.index_db import IndexWriter


def seed_index(index, songs=(), metadata=(), *, aliases=None):
    aliases = index._load_aliases() if aliases is None else aliases
    writer = IndexWriter(index._database, lambda kind, value: index._entity_forms(kind, value, aliases))
    try:
        writer.begin()
        for kind, name in metadata:
            if kind == "artists":
                writer.add_artist(name, name)
            elif kind == "albums":
                writer.add_album(name, name, "")
            else:
                writer._entity(kind, name)
        for offset, (title, artist, album) in enumerate(songs):
            writer.add_artist(artist, artist)
            writer.add_album(album, album, artist)
            writer.add_songs([(str(offset), title, artist, album, artist)])
        writer.commit()
    finally:
        writer.close()
