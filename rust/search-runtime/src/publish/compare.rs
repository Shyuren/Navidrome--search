use super::*;
use search_sidecar::index::DocumentError;

struct Comparison<'a> {
    cp: &'a Checkpoint,
    seen: Vec<bool>,
    sealed: bool,
    expected: usize,
    read: usize,
    checked: usize,
    next: usize,
}
impl<'a> Comparison<'a> {
    fn new(cp: &'a Checkpoint, sealed: bool) -> Self {
        Self {
            cp,
            seen: vec![false; cp.rows.len()],
            sealed,
            expected: cp.rows.iter().filter(|r| r.public.is_some()).count(),
            read: 0,
            checked: 0,
            next: 0,
        }
    }
    fn accept(&mut self, mut doc: Doc) -> std::result::Result<(), &'static str> {
        self.read += 1;
        let key = (
            isolation::kind(doc.key.kind),
            doc.key.id.as_str(),
            doc.library.as_str(),
        );
        // Only trust the sequential hint on an exact three-key match.
        let rows = &self.cp.rows;
        let index = if rows.get(self.next).is_some_and(|row| {
            let id = &row.identity;
            (id.kind.as_str(), id.id.as_str(), id.library.as_str()) == key
        }) {
            self.next
        } else {
            rows.binary_search_by(|r| {
                let id = &r.identity;
                (id.kind.as_str(), id.id.as_str(), id.library.as_str()).cmp(&key)
            })
            .map_err(|_| "extra")?
        };
        self.next = index + 1;
        let expected = self.cp.rows[index].public.as_ref().ok_or("extra")?;
        if self.seen[index] {
            return Err("duplicate");
        }
        if self.sealed && doc.key.kind == Kind::Song {
            if doc.instance != doc.key.id {
                return Err("instance");
            }
            // Normalize only the verified canonical instance for full Doc equality.
            doc.instance.clone_from(&expected.instance);
        }
        if doc.instance != expected.instance {
            return Err("instance");
        }
        if doc != *expected {
            return Err(if doc.edges != expected.edges {
                "edges"
            } else {
                "fields"
            });
        }
        self.seen[index] = true;
        self.checked += 1;
        Ok(())
    }
    fn finish(&self) -> std::result::Result<(), &'static str> {
        // Each accepted slot is public and unique, so cardinality proves coverage.
        if self.checked < self.expected {
            return Err("missing");
        }
        if self.read != self.expected || self.checked != self.expected {
            return Err("count");
        }
        Ok(())
    }
}
impl PublishAuthority {
    pub(super) fn compare_with(
        &self,
        cp: &Checkpoint,
        sealed: bool,
        stream: impl FnOnce(
            &mut dyn FnMut(Doc) -> std::result::Result<(), DocumentError>,
        ) -> std::result::Result<(), DocumentError>,
    ) -> Result<()> {
        self.trace.phase("publish.documents", "reader");
        let mut comparison = Comparison::new(cp, sealed);
        let mut mismatch = None;
        let result = stream(&mut |doc| {
            comparison.accept(doc).map_err(|code| {
                mismatch = Some(code);
                DocumentError::Rejected
            })
        });
        self.trace.update(|d| {
            d.publish_expected_docs = comparison.expected;
            d.publish_readback_docs = comparison.read;
            d.publish_compare_checked = comparison.checked;
        });
        if let Err(error) = result {
            let code = match error {
                DocumentError::Reader => "reader",
                DocumentError::Segment => "segment",
                DocumentError::Record => "record_missing",
                DocumentError::Decode => "decode",
                DocumentError::Rejected => {
                    self.trace
                        .phase("publish.compare", mismatch.unwrap_or("fields"));
                    return Err(Invalid);
                }
            };
            self.trace.phase("publish.documents", code);
            return Err(Invalid);
        }
        self.trace.phase("publish.compare", "count");
        comparison.finish().map_err(|code| {
            self.trace.phase("publish.compare", code);
            Invalid
        })
    }
}
