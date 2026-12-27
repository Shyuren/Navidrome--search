"""Offline only. PYTHONPATH=repo_root python -B reference.py <table>."""
import json
import sqlite3
import sys
import unicodedata as ud

from app import query_aliases as ref
from app.catalog_schema import NORMALIZER_VERSION, create_schema
from app.m5_kb.build import PUBLIC, digest, dictionary_digest, rules_digest


def unicode_data():
    parts, classes, pairs, digits = {}, {}, {}, []
    for point in range(0x110000):
        char = chr(point)
        if ud.category(char) == 'Nd':
            digits.append(char)
        if level := ud.combining(char):
            classes[char] = level
        raw = ud.decomposition(char)
        if raw:
            parts[char] = ud.normalize('NFKD', char)
            if not raw.startswith('<') and len(raw.split()) == 2:
                pair = ''.join(chr(int(item, 16)) for item in raw.split())
                if ud.normalize('NFC', pair) == char:
                    pairs[pair] = char
    return [parts, classes, pairs, ''.join(digits)]


def check_catalog():
    db = sqlite3.connect(':memory:')
    create_schema(db)
    for i, name in enumerate(['INVOKE', 'INVOKE', 'Realize', 'あんなに一緒だったのに'], 1):
        db.execute("INSERT INTO catalog_entity(pk,kind,upstream_id,name,missing,source_version) "
                   "VALUES(?,'song',?,?,0,1)", (i, str(i), name))
        key = NORMALIZER_VERSION + ':' + ref._normalize(name)
        db.execute("INSERT OR IGNORE INTO lexeme(key) VALUES(?)", (key,))
        db.execute("INSERT INTO entity_lexeme SELECT ?,pk FROM lexeme WHERE key=?", (i, key))
    ref.bind_catalog_aliases(db, 1)
    triggers = db.execute("SELECT DISTINCT l.key FROM alias_target a JOIN lexeme_form f ON f.pk=a.form_id JOIN lexeme l ON l.pk=f.lexeme_id").fetchall()
    assert triggers == [(NORMALIZER_VERSION + ":alias:机动战士高达",)]
    db.close()


def vectors():
    check_catalog()
    planner = ref.QueryExpander(None, None, None)
    assert planner.index is None and not planner.aliases.custom_path
    terms = dict.fromkeys(
        '高达seed|高达seed destiny|高达seed freedom|高达00|罪恶王冠|加州旅馆|老鹰乐队|四海一家|'
        '寂静之声|初恋|初恋宇多田光|宇多田光 初恋|青鸟生物股长|秘密 麦当娜|FF7|P5|初恋 宇多田光|'
        '宇多田光初恋|生物股长 青鸟|Madonna秘密|自由乔治迈克尔|江南风格|zhoujielun|zjl|'
        ' 高达ＳＥＥＤ |高达SEED-FREEDOM|罪惡王冠|zuiewangguan|加州旅館|Hotel California|'
        '老鷹樂隊|laoyingyuedui|天下一家|寂靜之聲|初戀|初恋未知歌手|青鸟|秘密|自由|江南Style|'
        '最终幻想7|最终幻想VII|周杰倫|βίος|初恋-宇多田光'.split('|'))
    for query in terms:
        for kinds in (['song'], ['artist']):
            yield [query, kinds, planner.plan(query, kinds)]
    for group in planner.aliases._lookup.values():
        terms.update(dict.fromkeys(group))
    for group in planner.foreign.tables:
        terms.update(dict.fromkeys(group))
    for group in ref._series():
        terms.update(dict.fromkeys(group))
    seen = set()
    for term in terms:
        for query in (term, f'"{term}"', term.upper(), ' '.join(term), term.swapcase(), f'  {term}  ', f'" {term.upper()} "', term.replace(' ', '')):
            if query in seen:
                continue
            seen.add(query)
            kinds = ['song', 'album', 'artist']
            yield [query, kinds, planner.plan(query, kinds)]
    assert len(seen) >= 5000


tables = {'unicode': unicode_data, 'series': lambda: list(ref._series()),
          'versions': lambda: [digest(PUBLIC), rules_digest(), dictionary_digest()],
          'golden': lambda: list(vectors())}
rows = tables[sys.argv[1]]()
print('[', ',\n'.join(json.dumps(row, ensure_ascii=False, separators=(',', ':'))
                      for row in rows), ']', sep='')
