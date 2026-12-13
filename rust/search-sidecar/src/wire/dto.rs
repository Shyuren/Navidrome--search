use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Kind {
    #[serde(rename = "song")]
    Song,
    #[serde(rename = "album")]
    Album,
    #[serde(rename = "artist")]
    Artist,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Version {
    #[serde(rename = "studio")]
    Studio,
    #[serde(rename = "live")]
    Live,
    #[serde(rename = "instrumental")]
    Instrumental,
    #[serde(rename = "cover")]
    Cover,
    #[serde(rename = "remix")]
    Remix,
    #[serde(rename = "unknown")]
    Unknown,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum EdgeRole {
    #[serde(rename = "primary")]
    Primary,
    #[serde(rename = "featured")]
    Featured,
    #[serde(rename = "album")]
    Album,
    #[serde(rename = "album_artist")]
    AlbumArtist,
    #[serde(rename = "artist")]
    Artist,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Role {
    #[serde(rename = "title")]
    Title,
    #[serde(rename = "artist")]
    Artist,
    #[serde(rename = "album")]
    Album,
    #[serde(rename = "version")]
    Version,
    #[serde(rename = "main")]
    Main,
    #[serde(rename = "featured")]
    Featured,
    #[serde(rename = "album-artist")]
    AlbumArtist,
    #[serde(rename = "writer")]
    Writer,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Lane {
    #[serde(rename = "literal")]
    Literal,
    #[serde(rename = "combination")]
    Combination,
    #[serde(rename = "pinyin")]
    Pinyin,
    #[serde(rename = "typo")]
    Typo,
    #[serde(rename = "longtail")]
    Longtail,
    #[serde(rename = "work_kb")]
    WorkKb,
    #[serde(rename = "semantic")]
    Semantic,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Cut {
    #[serde(rename = "soft")]
    Soft,
    #[serde(rename = "hard")]
    Hard,
    #[serde(rename = "forms")]
    Forms,
    #[serde(rename = "quota")]
    Quota,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Op {
    #[serde(rename = "put")]
    Put,
    #[serde(rename = "delete")]
    Delete,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum State {
    #[serde(rename = "building")]
    Building,
    #[serde(rename = "verified")]
    Verified,
    #[serde(rename = "published")]
    Published,
    #[serde(rename = "aborted")]
    Aborted,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Error {
    #[serde(rename = "invalid")]
    Invalid,
    #[serde(rename = "denied")]
    Denied,
    #[serde(rename = "stale")]
    Stale,
    #[serde(rename = "conflict")]
    Conflict,
    #[serde(rename = "size")]
    Size,
    #[serde(rename = "schema")]
    Schema,
    #[serde(rename = "busy")]
    Busy,
    #[serde(rename = "unready")]
    Unready,
    #[serde(rename = "corrupt")]
    Corrupt,
    #[serde(rename = "deadline")]
    Deadline,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Copy, Hash)]
pub enum Reason {
    #[serde(rename = "ok")]
    Ok,
    #[serde(rename = "invalid")]
    Invalid,
    #[serde(rename = "denied")]
    Denied,
    #[serde(rename = "stale")]
    Stale,
    #[serde(rename = "conflict")]
    Conflict,
    #[serde(rename = "size")]
    Size,
    #[serde(rename = "schema")]
    Schema,
    #[serde(rename = "busy")]
    Busy,
    #[serde(rename = "unready")]
    Unready,
    #[serde(rename = "corrupt")]
    Corrupt,
    #[serde(rename = "deadline")]
    Deadline,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Key {
    pub kind: Kind,
    pub id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edge {
    pub to: Key,
    pub role: EdgeRole,
    pub relation: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaType {
    Anime,
    Movie,
    Tv,
    Game,
    Other,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkRelation {
    Op,
    Ed,
    Ost,
    Insert,
    Theme,
    Other,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkSource {
    Tag,
    Kb,
    Curated,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CreditRole {
    Composer,
    Lyricist,
    Arranger,
    Conductor,
    Other,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Quant {
    Int8,
    F16,
    Bin,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum SemanticMode {
    #[default]
    Off,
    Auto,
    Hybrid,
}

impl SemanticMode {
    fn is_off(&self) -> bool {
        *self == Self::Off
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkRef {
    pub work_id: String,
    pub title: String,
    pub aliases: Vec<String>,
    pub media_type: MediaType,
    pub relation: WorkRelation,
    pub source: WorkSource,
    pub confidence: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditRef {
    pub role: CreditRole,
    pub name: String,
    pub aliases: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingRef {
    pub model_id: String,
    pub dim: u64,
    pub quant: Quant,
    pub vector_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Doc {
    pub key: Key,
    pub library: String,
    pub instance: String,
    pub name: String,
    pub aliases: Vec<String>,
    pub genres: Vec<String>,
    pub year: Option<u64>,
    pub duration_ms: Option<u64>,
    pub version: Version,
    pub mbid: Option<String>,
    pub isrc: Option<String>,
    pub edges: Vec<Edge>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub works: Vec<WorkRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub credits: Vec<CreditRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_ref: Option<EmbeddingRef>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    pub lane: Lane,
    pub start: u64,
    pub end: u64,
    pub role: Role,
    pub relation: Option<String>,
    pub related: Option<Key>,
    pub confidence: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hit {
    pub key: Key,
    pub library: String,
    pub score: i32,
    pub mask: u64,
    pub evidence: Vec<Evidence>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accepted {
    pub hit: u64,
    pub proof: Vec<u64>,
    pub primary_complete: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pair {
    pub kept: u64,
    pub dropped: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub ids: Vec<String>,
    pub year_min: Option<u64>,
    pub year_max: Option<u64>,
    pub genres: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub seq: u64,
    pub key: Key,
    pub op: Op,
    pub doc: Option<Vec<Doc>>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub v: u64,
    pub rid: Option<String>,
    pub error: Error,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ready {
    pub v: u64,
    pub ready: bool,
    pub gen: Option<String>,
    pub seq: u64,
    pub lag_ms: u64,
    pub schema: String,
    pub reason: Reason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kb_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_model: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acquire {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub gen: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcquireReply {
    pub v: u64,
    pub rid: String,
    pub lease: String,
    pub gen: String,
    pub rev: u64,
    pub seq: u64,
    pub ttl_ms: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Search {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub lease: String,
    pub gen: String,
    pub min_seq: u64,
    pub libraries: Vec<String>,
    pub kinds: Vec<Kind>,
    pub q: String,
    pub filters: Filter,
    pub limit: u64,
    #[serde(default, skip_serializing_if = "SemanticMode::is_off")]
    pub semantic_mode: SemanticMode,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchReply {
    pub v: u64,
    pub rid: String,
    pub gen: String,
    pub rev: u64,
    pub seq: u64,
    pub hits: Vec<Hit>,
    pub cut: Vec<Cut>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rank {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub lease: String,
    pub accepted: Vec<Accepted>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RankReply {
    pub v: u64,
    pub rid: String,
    pub order: Vec<u64>,
    pub folded: Vec<Pair>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub lease: String,
    pub rev: u64,
    pub refs: Vec<Key>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckReply {
    pub v: u64,
    pub rid: String,
    pub valid: bool,
    pub epoch: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub lease: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseReply {
    pub v: u64,
    pub rid: String,
    pub released: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Begin {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub gen: String,
    pub parent: Option<String>,
    pub base_seq: u64,
    pub schema: String,
    pub owner: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeginReply {
    pub v: u64,
    pub rid: String,
    pub tx: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub tx: String,
    pub part: u64,
    pub sha256: String,
    pub rows: Vec<Doc>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchReply {
    pub v: u64,
    pub rid: String,
    pub next_part: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delta {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub gen: String,
    pub rev: u64,
    pub from: u64,
    pub events: Vec<Event>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeltaReply {
    pub v: u64,
    pub rid: String,
    pub applied: u64,
    pub visible: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publish {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub tx: String,
    pub parent: Option<String>,
    pub through: u64,
    pub counts: Vec<u64>,
    pub digest: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishReply {
    pub v: u64,
    pub rid: String,
    pub gen: String,
    pub visible: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub tx: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatusReply {
    pub v: u64,
    pub rid: String,
    pub next_part: u64,
    pub digest: String,
    pub state: State,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Abort {
    pub v: u64,
    pub rid: String,
    pub budget_ms: u64,
    pub tx: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AbortReply {
    pub v: u64,
    pub rid: String,
    pub aborted: bool,
}
messages!(
    Key,
    Edge,
    WorkRef,
    CreditRef,
    EmbeddingRef,
    Doc,
    Evidence,
    Hit,
    Accepted,
    Pair,
    Filter,
    Event,
    Failure,
    Ready,
    Acquire,
    AcquireReply,
    Search,
    SearchReply,
    Rank,
    RankReply,
    Check,
    CheckReply,
    Release,
    ReleaseReply,
    Begin,
    BeginReply,
    Batch,
    BatchReply,
    Delta,
    DeltaReply,
    Publish,
    PublishReply,
    Status,
    StatusReply,
    Abort,
    AbortReply
);
