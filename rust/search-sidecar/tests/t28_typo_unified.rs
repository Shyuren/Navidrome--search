use search_sidecar::{index, recall::Engine, wire::*, Retrieval};
use serde_json::json;
use std::{
    io,
    ops::Range,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tantivy::{
    directory::{
        error::{DeleteError, OpenReadError, OpenWriteError},
        Directory, FileHandle, OwnedBytes, RamDirectory, WatchCallback, WatchHandle, WritePtr,
    },
    schema::IndexRecordOption,
    HasLen, Index, Term,
};

fn request() -> Search {
    serde_json::from_value(json!({
        "v":1,"rid":"a".repeat(32),"gen":"g","lease":"l","budget_ms":100,
        "libraries":["one"],"kinds":["song","artist","album"],"q":"pokemxn","min_seq":0,"limit":300,
        "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null}
    }))
    .unwrap()
}

fn docs(n: usize, libraries: &[&str]) -> Vec<Doc> {
    let mut docs = vec![];
    for library in libraries {
        for kind in ["album", "artist", "song"] {
            for i in 0..n {
                docs.push(serde_json::from_value(json!({
                    "key":{"kind":kind,"id":format!("{kind}{i:03}")},"library":library,"instance":"i",
                    "name":"pokemon","aliases":[],"genres":[if i%2 == 0 {"rock"} else {"pop"}],
                    "year":2000+i,"duration_ms":null,"version":"unknown","mbid":null,"isrc":null,"edges":[]
                })).unwrap());
            }
        }
    }
    docs
}

fn search(e: &Engine, r: &Search) -> SearchReply {
    let reply = e.search(r.clone()).unwrap();
    e.release(&r.lease);
    assert!(
        !reply.cut.contains(&Cut::Soft) && !reply.cut.contains(&Cut::Hard),
        "{r:?} {:?}",
        reply.cut
    );
    reply
}

#[test]
fn tied_typo_round_robin_and_limit_match_baseline() {
    let e = Engine::memory(docs(90, &["one"])).unwrap();
    let mut r = request();
    let full = search(&e, &r);
    assert_eq!(full.cut, [Cut::Quota]);
    // The original 40-proof round robin starts at album, independent of request order.
    let mut expected = vec![];
    for (kind, n) in [("album", 14), ("artist", 13), ("song", 13)] {
        expected.extend((0..n).map(|i| format!("{kind}{i:03}")));
    }
    assert!(full.hits.iter().all(|h| h.mask == 8));
    assert_eq!(
        full.hits
            .iter()
            .map(|h| h.key.id.clone())
            .collect::<Vec<_>>(),
        expected
    );
    r.kinds.reverse();
    assert_eq!(search(&e, &r), full);
    // Search exposes a limit; the caller takes its pages from the reserved prefix.
    for limit in [3, 6, 12] {
        r.limit = limit;
        let page = search(&e, &r);
        let end = limit as usize / 3;
        let expected: Vec<_> = [0, 14, 27]
            .into_iter()
            .flat_map(|start| full.hits[start..start + end].iter().cloned())
            .collect();
        assert_eq!(page.hits, expected);
    }
}

#[test]
fn filters_precede_each_kind_cap() {
    let e = Engine::memory(docs(8, &["hidden", "one", "two"])).unwrap();
    let mut r = request();
    let full = search(&e, &r);
    assert_eq!(full.hits.len(), 24);
    assert!(full.hits.iter().all(|h| h.library == "one" && h.mask == 8));
    for &kind in &r.kinds {
        let mut single = r.clone();
        single.kinds = vec![kind];
        assert_eq!(
            search(&e, &single).hits,
            full.hits
                .iter()
                .filter(|h| h.key.kind == kind)
                .cloned()
                .collect::<Vec<_>>()
        );
    }
    r.filters.genres = vec!["rock".into()];
    r.filters.year_min = Some(2001);
    r.filters.year_max = Some(2004);
    let reply = search(&e, &r);
    assert_eq!(reply.hits.len(), 6);
    assert!(reply
        .hits
        .iter()
        .all(|h| h.library == "one" && (h.key.id.ends_with("002") || h.key.id.ends_with("004"))));
    r.filters.ids = vec!["song004".into()];
    assert_eq!(search(&e, &r).hits, vec![reply.hits[5].clone()]);
}

// Observe real Tantivy posting opens, including those from fallback scorers.
// Identify byte ranges with independent reads to exclude unrelated lane I/O.
#[derive(Debug, Default)]
struct Reads {
    ranges: Mutex<Vec<Range<usize>>>,
    cancel_on: Mutex<Option<Range<usize>>>,
    cancelled: AtomicBool,
}
#[derive(Debug)]
struct Observed(Arc<dyn FileHandle>, Arc<Reads>);
impl HasLen for Observed {
    fn len(&self) -> usize {
        self.0.len()
    }
}
impl FileHandle for Observed {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.1.ranges.lock().unwrap().push(range.clone());
        if self.1.cancel_on.lock().unwrap().as_ref() == Some(&range) {
            self.1.cancelled.store(true, Ordering::Relaxed);
        }
        self.0.read_bytes(range)
    }
}
#[derive(Clone, Debug)]
struct Traced(RamDirectory, Arc<Reads>);
impl Directory for Traced {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let f = self.0.get_file_handle(path)?;
        if path.extension().is_some_and(|ext| ext == "idx") {
            Ok(Arc::new(Observed(f, self.1.clone())))
        } else {
            Ok(f)
        }
    }
    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.0.delete(path)
    }
    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.0.exists(path)
    }
    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.0.open_write(path)
    }
    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.0.atomic_read(path)
    }
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.0.atomic_write(path, data)
    }
    fn sync_directory(&self) -> io::Result<()> {
        self.0.sync_directory()
    }
    fn watch(&self, cb: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.0.watch(cb)
    }
}

#[test]
fn one_open_per_typo_posting_and_cancellation_during_scan() {
    let reads = Arc::new(Reads::default());
    let index = Index::create(
        Traced(RamDirectory::create(), reads.clone()),
        index::schema(),
        Default::default(),
    )
    .unwrap();
    index::build(&index, docs(60, &["one"])).unwrap();
    let e = Engine::open(&index, "g".into(), 0, 0).unwrap();
    let searcher = index.reader().unwrap().searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    let field = index.schema().get_field("short").unwrap();
    let inv = searcher.segment_reader(0).inverted_index(field).unwrap();
    reads.ranges.lock().unwrap().clear();
    for c in ["p", "o", "k", "e", "m", "n"] {
        assert!(inv
            .read_postings(
                &Term::from_field_text(field, c),
                IndexRecordOption::WithFreqs
            )
            .unwrap()
            .is_some());
    }
    let ranges = std::mem::take(&mut *reads.ranges.lock().unwrap());
    assert_eq!(ranges.len(), 6);
    let mut r = request();
    for genres in [vec![], vec!["rock".into()]] {
        r.filters.genres = genres;
        assert_eq!(search(&e, &r).hits.len(), 40);
        let actual = std::mem::take(&mut *reads.ranges.lock().unwrap());
        for range in &ranges {
            assert_eq!(actual.iter().filter(|x| *x == range).count(), 1);
        }
    }
    *reads.cancel_on.lock().unwrap() = Some(ranges[0].clone());
    assert_eq!(
        e.search_cancel(r.clone(), &reads.cancelled),
        Err(Error::Deadline)
    );
    *reads.cancel_on.lock().unwrap() = None;
    assert_eq!(search(&e, &r).hits.len(), 40);
    r.budget_ms = 0;
    assert_eq!(e.search(r), Err(Error::Deadline));
}
