"""L1 deterministic public-title normalization, shell stripping and lexicon."""

from __future__ import annotations

# L1 确定性标题清洗与系列词根识别：剥离原声带/包装/卷号/括号等外壳，拦截拼盘、翻唱与普通流行专辑。
# 只有能明确给出原声/影视上下文或可信系列词根的标题才放行到 L2/L3，把误召回挡在出网之前。
import re
import unicodedata as ud
from dataclasses import dataclass
from hashlib import sha256

from app.m5_kb.m6_contract import CONTEXT_COLLECTIONS, MEDIA_CONTEXT, OST_EXTENSIONS, SERIES_ROOTS

_DASH_RE = re.compile(r"[\u2010-\u2015\u2212\u2043\ufe58\ufe63]")
_SEPARATORS = " \t\r\n-_:：·・/|,，;；"
_TRIM_RE = re.compile(r"^[" + re.escape(_SEPARATORS) + r"]+|[" + re.escape(_SEPARATORS) + r"]+$")
_BOUNDARY_CHARS = r"&\s\-_:：·・/|,，\"'()\[\]{}（）【】《》「」『』"
_BOUNDARY_SEP = "[" + _BOUNDARY_CHARS + "]+"
_BOUNDARY_LOOKBEHIND = r"(?<![^" + _BOUNDARY_CHARS + r"])"
_SCRIPT_ADJACENT = r"[\u3040-\u30ff\u3400-\u9fff]"


def normalize_display(raw: str) -> str:
    """NFKC, dash and whitespace normalization while preserving display case."""
    text = ud.normalize("NFKC", raw)
    text = _DASH_RE.sub("-", text)
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"\s*-\s*", "-", text)
    return text.strip()


def fold_key(raw: str) -> str:
    """Case-folded comparison key used by matching and cache digests."""
    text = ud.normalize("NFKC", raw).casefold()
    text = _DASH_RE.sub(" ", text)
    text = re.sub(r"[\s\-_·・:：/|,，]+", " ", text)
    return " ".join(text.split())


def match_key(raw: str) -> str:
    """Exact-name comparison key: punctuation/space and case insensitive."""
    return re.sub(r"[\W_]+", "", fold_key(raw), flags=re.UNICODE)


def subtitle_parts(raw):
    """Only a long Latin subtitle following an explicit, intact work name."""
    text = normalize_display(raw).rstrip("-")
    text = re.sub(r"^(?:劇場版|剧场版|映画)\s*", "", text)
    parts = re.split(r"[-:：]", text, maxsplit=1)
    if len(parts) == 2 and re.fullmatch(r"[a-zA-Z '’]+", parts[1]):
        core = match_key(re.sub(r"\s+the movie$", "", parts[0], flags=re.I))
        subtitle = match_key(parts[1])
        if len(core) >= 6 and 10 <= len(subtitle) <= 128:
            return core, subtitle
    return "", ""


def close_subtitle(left, right):
    """At most one edit per ten letters, capped at two, with an exact core."""
    core, a = subtitle_parts(left)
    other, b = subtitle_parts(right)
    if not core or core != other:
        return False
    limit = min(2, min(len(a), len(b)) // 10)
    if abs(len(a) - len(b)) > limit:
        return False
    row = list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        prev, row = row, [i]
        for j, y in enumerate(b, 1):
            row.append(min(prev[j] + 1, row[-1] + 1, prev[j-1] + (x != y)))
        if min(row) > limit:
            return False
    return row[-1] <= limit


def canonical_name_digest(raw: str) -> str:
    return sha256(match_key(raw).encode("utf-8")).hexdigest()


# Longest shells first so "Original Motion Picture Score/Soundtrack" is not
# partially stripped by the shorter "soundtrack" token.
_SHELL_TOKENS: tuple[tuple[str, str], ...] = (
    ("original motion picture score/soundtrack", "soundtrack"),
    ("original motion picture soundtrack", "soundtrack"),
    ("original motion picture score", "soundtrack"),
    ("original sound track", "soundtrack"),
    ("original soundtrack", "soundtrack"),
    ("complete cd-box", "packaging"),
    ("complete cd box", "packaging"),
    ("song best box", "packaging"),
    ("オリジナル・サウンドトラック", "soundtrack"),
    ("オリジナルサウンドトラック", "soundtrack"),
    ("best box", "packaging"),
    ("movie", "wrapper"),
    ("single", "packaging"),
    ("シングル", "packaging"),
    ("单曲", "packaging"),
    ("劇中歌", "soundtrack"),
    ("主題歌・挿入歌集", "soundtrack"),
    ("主題歌&挿入歌集", "soundtrack"),
    ("オリジナルサウンドトラック盤", "soundtrack"),
    ("オリジナル・サウンドトラック盤", "soundtrack"),
    ("オリジナル サウンド トラック", "soundtrack"),
    ("complete soundtrack", "soundtrack"),
    ("original background music", "soundtrack"),
    ("original motion picture soundtrack album", "soundtrack"),
    ("original soundtrack album", "soundtrack"),
    ("the original soundtrack", "soundtrack"),
    ("ost collection", "soundtrack"),
    ("original bgm", "soundtrack"),
    ("bgm全集", "soundtrack"),
    ("主題歌大全集", "soundtrack"),
    ("主題歌ベストセレクション", "soundtrack"),
    ("サウンドトラック集", "soundtrack"),
    ("cd-box", "packaging"),
    ("cd box", "packaging"),
    ("电视原声带", "soundtrack"),
    ("電視原聲帶", "soundtrack"),
    ("电影原声带", "soundtrack"),
    ("電影原聲帶", "soundtrack"),
    ("原声带", "soundtrack"),
    ("原聲帶", "soundtrack"),
    *((token, "soundtrack") for token in OST_EXTENSIONS),
    *((token, "wrapper") for token in MEDIA_CONTEXT),
    *((token, "collection") for token in CONTEXT_COLLECTIONS),
    ("ベスト", "packaging"),
    ("サウンドトラック", "soundtrack"),
    ("soundtrack", "soundtrack"),
    ("ost", "soundtrack"),
    ("卷盘包装", "packaging"),
    ("卷盤包裝", "packaging"),
)

_SOUNDTRACK_HINT_RE = re.compile(
    r"(?:(?<![a-z])ost(?![a-z])|soundtrack|original\s+sound|原声|原聲|サウンドトラック|オリジナル"
    r"|主题曲|主題曲|主题歌|主題歌|插曲|テーマ|音楽集|音乐集)",
    re.IGNORECASE,
)
_COMPILATION_RE = re.compile(
    r"(?:多作品|拼盘|拼盤|合辑|合輯|合集|compilation|omnibus|multi[\s-]?work"
    r"|various\s+artists|群星)",
    re.IGNORECASE,
)
_COVER_RE = re.compile(
    r"(?:翻唱|翻唱集|翻唱輯|covers?\b|tribute|karaoke|卡拉\s*ok|伴奏集)",
    re.IGNORECASE,
)
_AMBIGUOUS_POP_RE = re.compile(
    r"(?:同名流行专辑|同名流行專輯|流行专辑|流行專輯|pop\s*album|ordinary\s+pop"
    r"|流行歌曲集)",
    re.IGNORECASE,
)
_FOREIGN_SCRIPT_RE = re.compile(r"[A-Za-z\u3040-\u30ff\u0400-\u04ff\uac00-\ud7af]")

# The frozen three groups are always present first; the extended built-in
# entries cover additional high-confidence public works from acceptance data.
_EXTRA_ROOT_GROUPS = (
    ("tokyo_ghoul", ("东京喰种", "東京喰種", "Tokyo Ghoul")),
    ("fuyao", ("扶摇", "扶揺", "Legend of Fuyao")),
)


@dataclass(frozen=True)
class RootGroup:
    key: str
    variants: tuple[str, ...]
    requires_context: bool = False
    parent_key: str | None = None


def _make_root_groups() -> tuple[RootGroup, ...]:
    groups: list[RootGroup] = []
    for key, raw_variants in SERIES_ROOTS.items():
        groups.append(
            RootGroup(
                key=key,
                variants=tuple(str(v) for v in raw_variants),
                requires_context=(key == "zi_o"),
                parent_key=("kamen_rider" if key == "zi_o" else None),
            )
        )
    for key, variants in _EXTRA_ROOT_GROUPS:
        groups.append(RootGroup(key=key, variants=tuple(str(v) for v in variants)))
    return tuple(groups)


def _variant_pattern(variant: str) -> re.Pattern[str]:
    folded = fold_key(variant)
    parts = [re.escape(part) for part in folded.split() if part]
    body = r"\s*".join(parts)
    if folded and folded[0].isascii() and folded[0].isalnum():
        body = r"(?<![0-9a-z])" + body
    if folded and folded[-1].isascii() and folded[-1].isalnum():
        body = body + r"(?![0-9a-z])"
    return re.compile(body, re.IGNORECASE)


@dataclass(frozen=True)
class Lexicon:
    """Extensible trilingual root dictionary."""

    groups: tuple[RootGroup, ...]

    def __post_init__(self):
        object.__setattr__(self, "groups", tuple(self.groups))
        for group in self.groups:
            if not isinstance(group, RootGroup):
                raise TypeError("RootGroup required")
            if not group.variants:
                raise ValueError("empty root group")

    @property
    def version(self) -> str:
        payload = "|".join(
            f"{group.key}:{','.join(group.variants)}:{int(group.requires_context)}"
            for group in self.groups
        )
        return sha256(payload.encode("utf-8")).hexdigest()

    def extend(self, groups) -> "Lexicon":
        seen = {group.key for group in self.groups}
        extra: list[RootGroup] = []
        for group in groups:
            if isinstance(group, RootGroup):
                item = group
            else:
                key, variants = group[0], group[1]
                item = RootGroup(key=str(key), variants=tuple(str(v) for v in variants))
            if item.key not in seen:
                extra.append(item)
                seen.add(item.key)
        return Lexicon(self.groups + tuple(extra))

    def match(self, text: str) -> tuple[RootGroup, ...]:
        folded = fold_key(text)
        matched: list[RootGroup] = []
        for group in self.groups:
            if any(_variant_pattern(variant).search(folded) for variant in group.variants):
                matched.append(group)
        return tuple(matched)


DEFAULT_LEXICON = Lexicon(_make_root_groups())


@dataclass(frozen=True)
class L1Result:
    status: str
    reason: str = ""
    cleaned_name: str = ""
    normalized_name: str = ""
    root_key: str = ""
    parent_root_key: str = ""
    verified_names: tuple[str, ...] = ()
    ost_like: bool = False
    soundtrack_evidence: bool = False
    shells_removed: tuple[str, ...] = ()
    requires_proven: bool = False
    has_foreign_name: bool = False
    work_context: bool = False

    @property
    def ok(self) -> bool:
        return self.status == "ok"

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "reason": self.reason,
            "cleaned_name": self.cleaned_name,
            "normalized_name": self.normalized_name,
            "root_key": self.root_key,
            "parent_root_key": self.parent_root_key,
            "verified_names": list(self.verified_names),
            "ost_like": self.ost_like,
            "soundtrack_evidence": self.soundtrack_evidence,
            "shells_removed": list(self.shells_removed),
            "requires_proven": self.requires_proven,
            "has_foreign_name": self.has_foreign_name,
            "work_context": self.work_context,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "L1Result":
        return cls(
            status=str(data.get("status", "")),
            reason=str(data.get("reason", "")),
            cleaned_name=str(data.get("cleaned_name", "")),
            normalized_name=str(data.get("normalized_name", "")),
            root_key=str(data.get("root_key", "")),
            parent_root_key=str(data.get("parent_root_key", "")),
            verified_names=tuple(data.get("verified_names", ())),
            ost_like=bool(data.get("ost_like", False)),
            soundtrack_evidence=bool(data.get("soundtrack_evidence", False)),
            shells_removed=tuple(data.get("shells_removed", ())),
            requires_proven=bool(data.get("requires_proven", False)),
            has_foreign_name=bool(data.get("has_foreign_name", False)),
            work_context=bool(data.get("work_context", False)),
        )


def _token_patterns(token: str) -> tuple[re.Pattern[str], re.Pattern[str], re.Pattern[str], re.Pattern[str]]:
    escaped = re.escape(token)
    leading = re.compile(r"^" + escaped + r"(?=$|" + _BOUNDARY_SEP + r")", re.IGNORECASE)
    trailing = re.compile(_BOUNDARY_LOOKBEHIND + escaped + r"$", re.IGNORECASE)
    # CJK/Japanese titles often glue shells without spaces (e.g. 奥特曼OST).
    leading_cjk = re.compile(
        r"^" + escaped + r"(?=" + _SCRIPT_ADJACENT + r")", re.IGNORECASE
    )
    trailing_cjk = re.compile(
        r"(?<=" + _SCRIPT_ADJACENT + r")" + escaped + r"$", re.IGNORECASE
    )
    return leading, trailing, leading_cjk, trailing_cjk


SOUNDTRACK_TOKENS = frozenset(t for t, k in _SHELL_TOKENS if k == "soundtrack")
_SHELL_PATTERNS = tuple(
    (token, kind, *_token_patterns(token))
    for token, kind in sorted(_SHELL_TOKENS, key=lambda pair: -len(pair[0]))
)
_TV_ANIME_WRAP_RE = re.compile(r"^(?:tvアニメ|テレビアニメ)\s*[「『](.+)[」』]$", re.IGNORECASE)
_BRACKET_WRAP_RE = re.compile(r"^[「『《【](.+)[」』》】]$")


_VOLUME = re.compile(
    r"\s*[(【\[]?(?:(?:vol(?:ume)?|disc|disk|cd|part)\.?\s*[-#]?\s*(?:\d{1,3}|[ivx]+)"
    r"|第?\s*[一二三四五六七八九十\d]+\s*[巻卷碟盘盤枚])[]】)]?$", re.I
)
_NUMBERED_RELEASE = re.compile(
    r"^(.*(?:サウンドトラック|サントラ|音楽集|全曲集|原声带|原聲帶|soundtrack|bgm|\bost))"
    r"\s*(?:no\.?\s*)?(?:\d{1,2}|[ivx]{1,4})$", re.I
)
_THEME = r"(?:主題歌|主题曲|主题歌|片头曲|片尾曲|オープニングテーマ|エンディングテーマ|opening theme|ending theme|theme song)"
_SINGLE = re.compile(
    rf"^(?:.+?\s*[(【\[]\s*)?(?:{'|'.join(map(re.escape, MEDIA_CONTEXT))})?\s*"
    rf"[「『《](?P<title>[^」』》]+)[」』》]\s*{_THEME}(?:\s*[「『《].+?[」』》])?[]】)]?$", re.I
)
_THEME_TITLE = re.compile(
    rf"^(.+?)\s*{_THEME}\s*[「『《][^」』》]+[」』》]$", re.I
)
_SUFFIX = re.compile(r"^(.+?)\s*[(【\[]([^()【】\[\]]+)[]】)]$")


# A date span is packaging only when attached to an explicit theme anthology.
_ANTHOLOGY = re.compile(
    r"^(.+?)(?:放送|誕生|生誕)?(?:\d{1,3}周年(?:記念)?)?"
    r"(?:主[題题][歌曲](?:大?全集|大全集|大?合集|大?集|選集|精选集|精選集|大全|総集編|ベスト|コレクション)"
    r"|(?:歴代|全|超)?主題歌(?:大全集|全集|集)|theme song collection)\s*"
    r"((?:19|20)\d\d)\s*-\s*((?:19|20)\d\d)$", re.I
)


def anthology_core(text: str) -> str:
    match = _ANTHOLOGY.fullmatch(normalize_display(text))
    if match and int(match[2]) < int(match[3]):
        return match[1].strip()
    return ""


_RELEASE_THEME = re.compile(
    rf"^.*?[「『《【](?P<title>[^」』》】]+)[」』》】]\s*{_THEME}"
    r"(?:\s*[\[({【].+?[\])}】])?$", re.I
)
_COLLECTION_WORD = r"(?:best|song|music|cd|box|collection|ベスト|ソング|アルバム|コレクション|ミュージック|ボックス)"
_THEME_SET = re.compile(
    rf"^(.+?)\s*主題歌\s*[&・]\s*挿入歌(?:集|\s*{_COLLECTION_WORD}(?:\s*{_COLLECTION_WORD})*)$", re.I
)
_QUOTED_DISC = re.compile(
    r"^(.+?)「[^」]+」(?:[一-鿿]?(?:CD|TV|BD)[ァ-ヿー]+"
    r"|[^「」]*(?:サウンド|トラック|コレクション|ソング|アルバム|音楽集)[ァ-ヿー]*)$", re.I
)
_EDITION = re.compile(r"^(.+?)(?:\s*-\s*|\s+)(?:deluxe|special|limited) edition$", re.I)
_COLLECTION = re.compile(
    r"^(.{5,}?)\s+(?:\d{1,3}(?:st|nd|rd|th) anniversary (?:best|collection)|"
    r"(?:vocal|theme)(?: songs?)? (?:album|collection|best))$", re.I
)


def _known_series_title(text: str) -> bool:
    key = match_key(text)
    return any(
        key == match_key(name)
        for group in DEFAULT_LEXICON.groups if not group.requires_context
        for name in group.variants
    ) or any(
        key == match_key(name)
        for parent in DEFAULT_LEXICON.groups for child in DEFAULT_LEXICON.groups
        if child.parent_key == parent.key for name in _combined_variants(parent, child)
    )


def _strip_shells(raw: str) -> tuple[str, tuple[str, ...], bool]:
    text = normalize_display(raw)
    core = anthology_core(text)
    if core:
        return core, ("theme song collection",), True
    removed: list[str] = []
    soundtrack = False
    # 最多循环剥 16 层外壳，防畸形标题或互相嵌套的括号触发死循环
    for _ in range(16):
        before = text
        text = _TRIM_RE.sub("", text)
        if soundtrack:
            text = text.strip("& ")
        if collection := _COLLECTION.fullmatch(text):
            text = collection[1]
            removed.append("theme song collection")
            soundtrack = True
            continue
        if not (_COVER_RE.search(raw) or _AMBIGUOUS_POP_RE.search(raw)
                or _COMPILATION_RE.search(raw)):
            theme_release = _RELEASE_THEME.fullmatch(text)
            if theme_release and DEFAULT_LEXICON.match(text) == DEFAULT_LEXICON.match(
                theme_release["title"]
            ):
                prefix = text[:theme_release.start("title") - 1].casefold()
                context = tuple(token for token in MEDIA_CONTEXT if prefix.endswith(token))
                return theme_release["title"], (*removed, *context, "theme song"), True
            collection = _THEME_SET.fullmatch(text)
            if collection:
                return collection[1], (*removed, "theme song collection"), True
            disc = _QUOTED_DISC.fullmatch(text) if "volume" in removed else None
            if disc and _known_series_title(disc[1]):
                return disc[1], (*removed, "soundtrack"), True
        edition = _EDITION.fullmatch(text)
        if edition:
            text = edition[1]
            removed.append("edition")
            continue
        single = _SINGLE.fullmatch(text)
        if single:
            removed.append("theme song")
            soundtrack = True
            text = single["title"]
            continue
        theme = _THEME_TITLE.fullmatch(text)
        if theme:
            removed.append("theme song")
            soundtrack = True
            text = theme[1]
            continue
        numbered = _NUMBERED_RELEASE.fullmatch(text)
        if numbered:
            removed.append("volume")
            text = numbered[1]
            continue
        volume = _VOLUME.search(text)
        if volume and (
            volume[0][0].isspace()
            or not volume.start()
            or not text[volume.start() - 1].isascii()
            or not text[volume.start() - 1].isalnum()
        ):
            removed.append("volume")
            text = text[:volume.start()]
            continue
        suffix = _SUFFIX.fullmatch(text)
        if suffix:
            inner = suffix[2].strip()
            if not soundtrack and any(suffix[1].casefold().endswith(" " + token)
                                      for token in SOUNDTRACK_TOKENS):
                text = suffix[1]
                removed.append("subtitle")
                continue
            if inner.casefold() in SOUNDTRACK_TOKENS or (soundtrack and not re.search(
                    r"\d|season|第|篇|編|cover|翻唱|合集|合辑|pop", inner, re.I)):
                removed.append(inner.casefold() if not soundtrack else "subtitle")
                soundtrack = True
                text = suffix[1]
                continue
        match = _TV_ANIME_WRAP_RE.match(text)
        if match:
            text = _TRIM_RE.sub("", match.group(1))
            removed.append("tvアニメ")
            continue
        changed = False
        for token, kind, leading, trailing, leading_cjk, trailing_cjk in _SHELL_PATTERNS:
            if leading.match(text):
                text = _TRIM_RE.sub("", leading.sub("", text, count=1))
                removed.append(token)
                if kind == "soundtrack":
                    soundtrack = True
                changed = True
                break
            if trailing.search(text):
                text = _TRIM_RE.sub("", trailing.sub("", text, count=1))
                removed.append(token)
                if kind == "soundtrack":
                    soundtrack = True
                changed = True
                break
            if leading_cjk is not None and leading_cjk.match(text):
                text = _TRIM_RE.sub("", leading_cjk.sub("", text, count=1))
                removed.append(token)
                if kind == "soundtrack":
                    soundtrack = True
                changed = True
                break
            if trailing_cjk is not None and trailing_cjk.search(text):
                text = _TRIM_RE.sub("", trailing_cjk.sub("", text, count=1))
                removed.append(token)
                if kind == "soundtrack":
                    soundtrack = True
                changed = True
                break
        if not changed:
            # TVアニメ「...」 often loses its prefix leaving bare quotes.
            bracket = _BRACKET_WRAP_RE.match(text)
            if bracket and (soundtrack or set(removed).intersection(MEDIA_CONTEXT)):
                text = _TRIM_RE.sub("", bracket.group(1))
                changed = True
            elif not text:
                changed = False
        if text == before:
            break
    if set(removed).intersection(CONTEXT_COLLECTIONS):
        soundtrack |= bool(set(removed).intersection(MEDIA_CONTEXT)) or any(
            match_key(text).startswith(match_key(root))
            for group in DEFAULT_LEXICON.groups
            if not group.requires_context
            for root in group.variants
        )
    return text, tuple(removed), soundtrack


def _combined_variants(parent: RootGroup, child: RootGroup) -> tuple[str, ...]:
    names: list[str] = []
    count = max(len(parent.variants), len(child.variants))
    for index in range(count):
        left = parent.variants[min(index, len(parent.variants) - 1)]
        right = child.variants[min(index, len(child.variants) - 1)]
        separator = " " if left[-1:].isascii() and right[:1].isascii() else ""
        names.append(left + separator + right)
    return tuple(dict.fromkeys(names))


def _verified_names_for(groups: tuple[RootGroup, ...]) -> tuple[str, ...]:
    if len(groups) == 2:
        return _combined_variants(groups[0], groups[1])
    names: list[str] = []
    for group in groups:
        names.extend(group.variants)
    return tuple(dict.fromkeys(names))


def analyze_l1(raw: str, lexicon: Lexicon | None = None) -> L1Result:
    """Clean a public title and decide whether it is eligible for L2/L3."""
    lexicon = DEFAULT_LEXICON if lexicon is None else lexicon
    if not isinstance(raw, str) or not raw.strip():
        return L1Result(status="rejected", reason="empty-shell")

    cleaned, removed, stripped_soundtrack = _strip_shells(raw)
    if not cleaned or not match_key(cleaned):
        return L1Result(
            status="rejected",
            reason="empty-shell",
            shells_removed=removed,
        )

    normalized = fold_key(cleaned)
    if not normalized:
        return L1Result(status="rejected", reason="empty-shell", shells_removed=removed)

    soundtrack_evidence = stripped_soundtrack or bool(
        _SOUNDTRACK_HINT_RE.search(raw) or _SOUNDTRACK_HINT_RE.search(cleaned)
    )
    ost_like = soundtrack_evidence

    if _COMPILATION_RE.search(cleaned):
        return L1Result(
            status="rejected",
            reason="compilation",
            cleaned_name=cleaned,
            normalized_name=normalized,
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
        )
    if _COVER_RE.search(cleaned):
        return L1Result(
            status="rejected",
            reason="cover",
            cleaned_name=cleaned,
            normalized_name=normalized,
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
        )
    if _AMBIGUOUS_POP_RE.search(cleaned):
        return L1Result(
            status="rejected",
            reason="ambiguous-pop",
            cleaned_name=cleaned,
            normalized_name=normalized,
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
        )

    matched = lexicon.match(cleaned)
    if len(matched) <= 1 and stripped_soundtrack and cleaned:
        # Recover split CJK and punctuation only for exact lexicon spellings.
        if _known_series_title(cleaned):
            key = match_key(cleaned)
            matched = tuple(g for g in lexicon.groups if any(
                match_key(v) in key for v in g.variants
            ))
    has_foreign = bool(_FOREIGN_SCRIPT_RE.search(cleaned))
    work_context = bool(matched) or bool(
        re.search(
            r"(?:tv|anime|アニメ|映画|movie|series|シリーズ|season|第.季|年|版)",
            cleaned,
            re.IGNORECASE,
        )
    )

    explicit_context = bool(set(removed).intersection(MEDIA_CONTEXT))
    if not matched and (stripped_soundtrack or explicit_context):
        return L1Result(
            status="ok",
            cleaned_name=cleaned,
            normalized_name=normalized,
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
            has_foreign_name=has_foreign,
            work_context=True,
        )
    if not matched:
        reason = "no-series-root" if ost_like else "ordinary-pop"
        return L1Result(
            status="rejected",
            reason=reason,
            cleaned_name=cleaned,
            normalized_name=normalized,
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
            has_foreign_name=has_foreign,
            work_context=work_context,
        )

    by_key = {group.key: group for group in matched}
    requires_proven = False
    parent_key = ""
    if set(by_key) == {"kamen_rider", "zi_o"}:
        ordered_groups = (
            by_key["kamen_rider"],
            by_key["zi_o"],
        )
        root_key = "zi_o"
        parent_key = "kamen_rider"
    elif len(matched) > 1:
        # 单个标题同时命中两个无父子关系的系列词根（如奥特曼+假面骑士），视作跨作品拼盘直接拒掉
        # Two unrelated roots in one title is a crossover/compilation album.
        return L1Result(
            status="rejected",
            reason="compilation",
            cleaned_name=cleaned,
            normalized_name=normalized,
            verified_names=_verified_names_for(matched),
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
            has_foreign_name=has_foreign,
            work_context=work_context,
        )
    else:
        group = matched[0]
        ordered_groups = (group,)
        root_key = group.key
        parent_key = ""
        if group.requires_context:
            requires_proven = True

    verified = _verified_names_for(ordered_groups)

    # A bare series root (even with only packaging such as CD-BOX) is not
    # enough evidence to send a binding request.
    root_only = any(match_key(cleaned) == match_key(name) for name in verified)
    if not root_only:
        # 标题含具体子作品名（如“假面骑士电王”）时清空 verified_names，禁止借用父系列别名做精确匹配
        # A child title cannot borrow the parent's exact match or aliases.
        if root_key in ("kamen_rider", "ultraman"):
            parent_key = root_key
        verified = ()
    if (
        not stripped_soundtrack
        and (not root_only or len(ordered_groups) > 1)
        and (
            re.search(r"(?:^|\s)(?:best|greatest hits)$", cleaned, re.I)
            or set(removed).intersection({"cd-box", "cd box", "complete cd-box", "complete cd box"})
        )
    ):
        return L1Result(
            status="rejected", reason="ordinary-pop", cleaned_name=cleaned, shells_removed=removed
        )
    if (
        root_only
        and not explicit_context
        and not soundtrack_evidence
        and not (parent_key and len(ordered_groups) == 2)
    ):
        return L1Result(
            status="rejected",
            reason="series-root-only",
            cleaned_name=cleaned,
            normalized_name=normalized,
            root_key=root_key,
            parent_root_key=parent_key,
            verified_names=verified,
            shells_removed=removed,
            ost_like=ost_like,
            soundtrack_evidence=soundtrack_evidence,
            requires_proven=requires_proven,
            has_foreign_name=has_foreign,
            work_context=work_context,
        )

    return L1Result(
        status="ok",
        cleaned_name=cleaned,
        normalized_name=normalized,
        root_key=root_key,
        parent_root_key=parent_key,
        verified_names=verified,
        ost_like=ost_like,
        soundtrack_evidence=soundtrack_evidence,
        shells_removed=removed,
        requires_proven=requires_proven,
        has_foreign_name=has_foreign,
        work_context=work_context,
    )


def clean_l1(raw: str, lexicon: Lexicon | None = None) -> L1Result:
    return analyze_l1(raw, lexicon)


def strip_l1_shells(raw: str) -> tuple[str, tuple[str, ...], bool]:
    """Pure shell-stripping helper exposed for focused L1 assertions."""
    return _strip_shells(raw)


def default_lexicon() -> Lexicon:
    return DEFAULT_LEXICON
