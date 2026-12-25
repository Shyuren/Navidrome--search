//! Small, immutable base-song projections for the Work-KB integration slice.
use super::*;
use serde::{Deserialize, Serialize};
use tantivy::store::StoreReader;

pub(super) type Projections = HashMap<String, Box<[u8]>>;
const MAX_KEYS: usize = 40_000;
const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
pub(super) struct Base {
    pub doc: Doc,
    pub name: Name,
}
#[derive(Deserialize, Serialize)]
pub(super) struct Name {
    pub simple: String,
}

pub(super) fn address(
    searcher: &Searcher,
    pk: &str,
    check: impl Fn() -> Result<(), Error>,
) -> Result<Option<DocAddress>, Error> {
    let term = Term::from_field_text(searcher.schema().get_field("pk").unwrap(), pk);
    for (ordinal, segment) in searcher.segment_readers().iter().enumerate() {
        check()?;
        let inverted = segment
            .inverted_index(term.field())
            .map_err(|_| Error::Corrupt)?;
        let Some(mut postings) = inverted
            .read_postings(&term, IndexRecordOption::Basic)
            .map_err(|_| Error::Corrupt)?
        else {
            continue;
        };
        while postings.doc() != TERMINATED && segment.is_deleted(postings.doc()) {
            check()?;
            postings.advance();
        }
        if postings.doc() != TERMINATED {
            return Ok(Some(DocAddress::new(ordinal as u32, postings.doc())));
        }
    }
    Ok(None)
}

pub(super) fn read(
    searcher: &Searcher,
    addr: DocAddress,
    store: &mut Option<(usize, StoreReader)>,
) -> Result<Base, Error> {
    let ordinal = addr.segment_ord as usize;
    if store.as_ref().is_none_or(|(i, _)| *i != ordinal) {
        *store = Some((
            ordinal,
            searcher
                .segment_reader(addr.segment_ord)
                .get_store_reader(1)
                .map_err(|_| Error::Corrupt)?,
        ));
    }
    let raw = store
        .as_ref()
        .ok_or(Error::Corrupt)?
        .1
        .get_document_bytes(addr.doc_id)
        .map_err(|_| Error::Corrupt)?;
    let bytes = record_payload(&raw, searcher.schema().get_field("record").unwrap())?;
    serde_json::from_slice(bytes).map_err(|_| Error::Corrupt)
}

// Resolve only bound keys against this immutable generation, then visit them
// in store order with a single block. Cache neither eligibility nor evidence.
// A miss (including a failed read) goes through the ordinary checked path.
pub(super) fn build(searcher: &Searcher, handle: &crate::work_kb::WorkKbHandle) -> Projections {
    #[cfg(test)]
    if let Some(id) = handle.identity() {
        super::soft_budget::before_build(id);
    }
    let mut remaining = MAX_BYTES;
    let mut pending = Vec::new();
    for pk in handle.binding_keys().take(MAX_KEYS).flatten() {
        let Some(next) = remaining.checked_sub(pk.capacity()) else {
            break;
        };
        if let Ok(Some(addr)) = address(searcher, &pk, || Ok(())) {
            pending.push((addr, pk));
            remaining = next;
        }
    }
    pending.sort_unstable();
    pending.dedup();
    let mut store = None;
    let mut cache = HashMap::new();
    for (addr, pk) in pending {
        let Ok(base) = read(searcher, addr, &mut store) else {
            continue;
        };
        let Ok(bytes) = serde_json::to_vec(&base) else {
            continue;
        };
        let Some(next) = remaining.checked_sub(bytes.len()) else {
            break;
        };
        cache.insert(pk, bytes.into_boxed_slice());
        remaining = next;
    }
    cache
}
