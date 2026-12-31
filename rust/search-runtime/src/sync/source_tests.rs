use super::*;
pub(super) struct Pages {
    now: Instant,
    rows: Vec<Record>,
    calls: usize,
    fault: &'static str,
}
impl Api for Pages {
    fn now(&self) -> Instant {
        self.now
    }
    fn sleep(&mut self, d: Duration) {
        self.now += d
    }
    fn probe(&mut self, deadline: Instant) -> Result<(Scope, String)> {
        if self.calls == 2 {
            match self.fault {
                "reauth_timeout" => return Err(Error::Deadline),
                "reauth_drift" => return Err(Error::Drift),
                "reauth_forbidden" => return Err(Error::Forbidden),
                "reauth_late" => self.now = deadline,
                _ => (),
            }
        }
        Ok((
            scope(),
            if self.fault == "different" && self.calls > 0 {
                "other"
            } else {
                "raw"
            }
            .into(),
        ))
    }
    fn descending(
        &mut self,
        k: Kind,
        start: usize,
        end: usize,
        deadline: Instant,
    ) -> Result<Response> {
        self.calls += 1;
        if self.calls == 2 && self.fault.starts_with("reauth_") {
            if self.fault == "reauth_wait" {
                self.now = deadline;
            }
            return Err(Error::Unauthorized);
        }
        match self.fault {
            "expired" | "different" if self.calls == 2 => return Err(Error::Unauthorized),
            "401" => return Err(Error::Unauthorized),
            "403" => return Err(Error::Forbidden),
            "429" if self.calls == 1 => return Ok(Response::RetryAfter(Duration::from_secs(3))),
            "timeout" => return Ok(Response::RetryAfter(Duration::from_secs(60))),
            _ => (),
        }
        let all = if k == Kind::Song {
            self.rows.as_slice()
        } else {
            &[]
        };
        let mut rows = all[start..end.min(all.len())].to_vec();
        if self.calls == 4 && self.fault == "drift" {
            rows[0].copies.push("changed".into())
        }
        Ok(Response::Page(Page {
            total: all.len(),
            rows,
        }))
    }
}
pub(super) fn pages(fault: &'static str) -> ApiSource<Pages> {
    ApiSource {
        api: Pages {
            now: Instant::now(),
            rows: (0..502).map(|i| row(Kind::Song, &i.to_string())).collect(),
            calls: 0,
            fault,
        },
        page_size: 250,
    }
}
#[test]
fn full_scan_401_remains_unauthorized_until_reauthenticated() {
    for fault in [
        "reauth_timeout",
        "reauth_wait",
        "reauth_drift",
        "reauth_late",
    ] {
        let mut source = pages(fault);
        assert!(
            matches!(source.scan(None), Err(Error::Unauthorized)),
            "{fault}"
        );
        assert_eq!(source.api.calls, 2);
    }
    assert!(matches!(
        pages("reauth_forbidden").scan(None),
        Err(Error::Forbidden)
    ));
}

#[test]
fn api_pages_and_deadline() {
    let mut s = pages("429");
    let t = s.api.now;
    assert_eq!(s.scan(Some(1000 * SECOND)).unwrap().rows.len(), 502);
    assert_eq!(s.api.calls, 9);
    assert!(s.api.now - t >= Duration::from_secs(12));
    let mut full = pages("");
    let start = full.api.now;
    InventoryPair::read(&mut full, &policy()).unwrap();
    assert_eq!(full.api.calls, 10);
    assert!(full.api.now - start < Duration::from_secs(1));
    let mut expired = pages("expired");
    assert_eq!(expired.scan(None).unwrap().rows.len(), 502);
    assert_eq!(expired.api.calls, 7);
    assert!(matches!(pages("different").scan(None), Err(Error::Scope)));
    let mut s = pages("drift");
    assert!(matches!(s.scan(Some(0)), Err(Error::Drift)));
    let mut s = pages("");
    s.api.rows[250] = s.api.rows[249].clone();
    assert!(matches!(s.scan(None), Err(Error::Drift)));
    let mut s = pages("");
    s.api.rows[251].updated_at += 1;
    assert!(matches!(s.scan(Some(0)), Err(Error::Drift)));
    assert!(matches!(pages("timeout").scan(None), Err(Error::Deadline)));
    for fault in ["401", "403"] {
        let p = policy();
        let (cp, db) = setup(&mut Fake(vec![row(Kind::Song, "s")]), &p);
        assert!(db.poll(&cp, &mut pages(fault), &p, 0).is_err());
        let current = db.current().unwrap();
        assert!(current.frozen);
        assert_eq!(current.disabled, fault == "403");
    }
}
struct Change(Fake, Fake);
impl Source for Change {
    fn scan(&mut self, lo: Option<i64>) -> Result<Scan> {
        std::mem::swap(&mut self.0, &mut self.1);
        self.0.scan(lo)
    }
}
#[test]
fn inventories_require_exact_scope_and_ids() {
    let p = policy();
    let a = row(Kind::Song, "a");
    let b = row(Kind::Song, "b");
    let mut src = Fake(vec![a.clone(), b.clone()]);
    let (cp, db) = setup(&mut src, &p);
    for t in [-1, INVENTORY_SECONDS] {
        assert_eq!(db.poll(&cp, &mut src, &p, t), Err(Error::InventoryDue))
    }
    let mut change = Change(Fake(vec![a.clone()]), Fake(vec![b.clone()]));
    let approved = BTreeSet::from([Identity::of(&a.doc)]);
    assert_eq!(
        db.inventory(&cp, &mut change, &p, 10, approved.clone()),
        Err(Error::Inventory)
    );
    src.0.pop();
    assert_eq!(
        db.inventory(&cp, &mut src, &p, 10, approved),
        Err(Error::Inventory)
    );
    assert_eq!(db.current().unwrap(), cp);
    assert!(db.fences().unwrap().is_empty());
    let mut other = a.clone();
    other.doc.library = "2".into();
    let mut z = b.clone();
    z.doc.library = "2".into();
    let mut src = Fake(vec![a.clone(), other, b, z]);
    let (cp, db) = setup(&mut src, &p);
    src.0.remove(0);
    assert!(
        matches!(db.inventory(&cp,&mut src,&p,10,BTreeSet::from([Identity::of(&a.doc)])),Err(Error::CandidateRequired(c)) if c.reason=="partial_library")
    );
    assert!(db.pending().unwrap().is_none())
}
#[test]
fn dangling_and_hidden() {
    let p = policy();
    let mut a = row(Kind::Song, "s");
    a.doc.edges.push(edge(Kind::Album, "a"));
    let b = row(Kind::Album, "a");
    let mut src = Fake(vec![a, b.clone()]);
    let (cp, db) = setup(&mut src, &p);
    src.0.pop();
    assert_eq!(
        db.inventory(&cp, &mut src, &p, 1, BTreeSet::from([Identity::of(&b.doc)])),
        Err(Error::Closure)
    );
    src.0.push(b);
    src.0[0].doc.name = "X\u{92}Y".into();
    assert!(matches!(db.poll(&cp,&mut src,&p,1),Err(Error::CandidateRequired(c)) if c.disabled));
    assert_eq!(db.fences().unwrap().len(), 2);
    let (cp, db) = setup(&mut src, &p);
    let hidden = Identity::of(&src.0.remove(0).doc);
    let stage = db
        .inventory(&cp, &mut src, &p, 1, BTreeSet::from([hidden.clone()]))
        .unwrap();
    assert!(stage.events.is_empty());
    assert_eq!(stage.checkpoint.position, cp.position);
    assert!(db.fences().unwrap().contains(&hidden));
}
#[test]
fn nanos_and_offsets() {
    assert_eq!(timestamp("1970-01-01T00:00:00Z"), Ok(0));
    assert_eq!(
        timestamp("1970-01-01 01:00:00.123456789+01:00"),
        Ok(123456789)
    );
    assert_eq!(timestamp("2000-02-29 00:00:00"), Ok(951782400 * SECOND));
    for s in ["2001-02-29 00:00:00", "1970-01-01T00:00:00.1234567890Z", ""] {
        assert_eq!(timestamp(s), Err(Error::Invalid))
    }
}

#[test]
fn rejected_name_shapes_and_policy_drift() {
    let mut track = row(Kind::Song, "s");
    let mut p = policy();
    let mut source = Fake(vec![track.clone()]);
    let (cp, db) = setup(&mut source, &p);
    p.version = "next".into();
    assert!(matches!(db.poll(&cp,&mut source,&p,1),Err(Error::CandidateRequired(c)) if c.disabled));
    for invalid in [
        "\u{92} title",
        "A\u{92}\u{92}B",
        "A\u{8d}B",
        "A\x10\x10B",
        "A \u{90}B",
        "\u{92}",
    ] {
        track.doc.name = invalid.into();
        assert_eq!(p.member("api", track.clone()), Err(Error::Name));
    }
}

#[test]
fn m6_requires_exact_manual_and_native_sets() {
    let mut tracks = vec![
        row(Kind::Artist, "ar"),
        row(Kind::Song, "a"),
        row(Kind::Song, "b"),
    ];
    tracks[0].doc.name = " ".into();
    tracks[1].doc.name = "Example secret:abcdef".into();
    tracks[2].doc.name = "Example secret:ghijkl".into();
    let mut m = isolation::M6 {
        decision: "A_modified_offline_only".into(),
        songs: BTreeMap::new(),
        artists: BTreeMap::new(),
        native_d_keys: BTreeSet::new(),
    };
    for r in &tracks {
        let id = Identity::of(&r.doc);
        let key = format!("api|1|{}|{}", id.kind, id.id);
        let map = if id.kind == "song" {
            &mut m.songs
        } else {
            &mut m.artists
        };
        map.insert(
            hash(key.as_bytes()),
            hash(format!("{key}|{}", r.doc.name).as_bytes()),
        );
    }
    for i in 0..5 {
        let mut d = row(Kind::Song, &i.to_string());
        d.doc.name = "\u{92}Hidden".into();
        m.native_d_keys.insert(Identity::of(&d.doc));
        tracks.push(d);
    }
    tracks.push(row(Kind::Song, "normal"));
    let mut p = policy();
    p.m6 = Some(m);
    let mut src = Fake(tracks);
    let (cp, db) = setup(&mut src, &p);
    assert_eq!(cp.signatures.len(), 1);
    src.0[1].doc.name = "Example secret:mnopqr".into();
    assert!(matches!(db.poll(&cp,&mut src,&p,1),Err(Error::CandidateRequired(c)) if c.disabled));
}

impl Pages {
    pub(super) fn at_watermark(&mut self, watermark: i64) {
        for r in &mut self.rows {
            r.updated_at = watermark;
        }
    }

    pub(super) fn request_count(&self) -> usize {
        self.calls
    }
}

#[test]
fn poll_partial_library_removal_with_survivor_update() {
    let p = policy();
    let a = row(Kind::Song, "shared");
    let mut b = a.clone();
    b.doc.library = "2".into();
    let mut src = Fake(vec![a.clone(), b]);
    let (cp, db) = setup(&mut src, &p);
    src.0.remove(0);
    src.0[0].doc.name = "updated".into();
    src.0[0].updated_at += SECOND;
    let stage = db.poll(&cp, &mut src, &p, 1).unwrap();
    let pending = db.pending().unwrap().unwrap();
    assert_eq!(pending, stage);
    assert_eq!(pending.removed, BTreeSet::from([Identity::of(&a.doc)]));
    assert_eq!(db.fences().unwrap(), pending.removed);
    assert_eq!(pending.checkpoint.rows.len(), 1);
    let survivor = &src.0[0].doc;
    assert_eq!(pending.checkpoint.rows[0].public.as_ref(), Some(survivor));
    assert_eq!(pending.events.len(), 1);
    assert_eq!(pending.events[0].op, wire::Op::Put);
    assert_eq!(
        pending.events[0].doc.as_deref(),
        Some(std::slice::from_ref(survivor))
    );
    let mut engine = Engine::new(&cp);
    let committed = db.dispatch(&mut engine).unwrap();
    assert_eq!(committed, pending.checkpoint);
    assert_eq!(committed.deletion_epoch.0, cp.deletion_epoch.0 + 1);
    assert!(!committed.frozen && !committed.disabled);
    assert!(db.pending().unwrap().is_none());

    src.0[0].doc.name = "next".into();
    src.0[0].updated_at += SECOND;
    let next = db.poll(&committed, &mut src, &p, 2).unwrap();
    assert!(next.removed.is_empty());
    assert_eq!(next.checkpoint.position.seq, committed.position.seq + 1);
    assert_eq!(
        db.dispatch(&mut engine).unwrap().rows[0].public.as_ref(),
        Some(&src.0[0].doc)
    );
    assert_eq!(db.fences().unwrap(), pending.removed);
}

#[test]
fn quarantine_with_closure_overflow_disables_generation() {
    let p = policy();
    let mut src = Fake(vec![row(Kind::Song, "existing")]);
    let (cp, db) = setup(&mut src, &p);
    src.0[0].doc.name = "X\u{92}Y".into();
    src.0
        .extend((0..10_000).map(|i| row(Kind::Song, &i.to_string())));
    src.0.swap(0, 10_000);
    assert!(matches!(db.poll(&cp, &mut src, &p, 1),
        Err(Error::CandidateRequired(c)) if c.disabled && c.reason == "closure"));
    assert!(db.current().unwrap().disabled);
    assert!(db.fence_count().unwrap() > 0);
    assert!(db.fenced(&cp.rows[0].identity).unwrap());
    assert!(db.pending().unwrap().is_none());
}

#[test]
fn inventory_gate_uses_elapsed_utc_seconds() {
    let seconds = |s| timestamp(s).unwrap().div_euclid(SECOND);
    let p = policy();
    let mut src = Fake(vec![row(Kind::Song, "s")]);
    let mut cp = base(&InventoryPair::read(&mut src, &p).unwrap(), &p);
    cp.last_full_inventory_at = seconds("2026-01-01T07:05:00-05:00");
    let db = Outbox::open(":memory:".as_ref(), &cp).unwrap();
    let due = seconds("2026-01-04 20:05:00+08:00");
    assert_eq!(db.poll(&cp, &mut src, &p, due), Err(Error::InventoryDue));
    assert!(db.poll(&cp, &mut src, &p, due - 1).is_ok());
}

#[test]
fn streaming_inventory_large_exact_and_restart() {
    struct Stream {
        pass: usize,
        restarted: bool,
        fault: &'static str,
    }
    impl Api for Stream {
        fn probe(&mut self, _: Instant) -> Result<(Scope, String)> {
            Ok((scope(), "scan".into()))
        }
        fn full_scan_budget(&self) -> (usize, Duration) {
            (100, Duration::from_secs(60))
        }
        fn full_interval(&self) -> Duration {
            Duration::ZERO
        }
        fn begin_scan(&mut self, _: bool) {
            self.pass += 1
        }
        fn descending(
            &mut self,
            k: Kind,
            start: usize,
            end: usize,
            _: Instant,
        ) -> Result<Response> {
            if k != Kind::Song {
                return Ok(Response::Page(Page {
                    total: 0,
                    rows: vec![],
                }));
            }
            if self.pass == 2 && start == 500 && self.fault == "restart" {
                self.restarted = true;
                return Err(Error::Unauthorized);
            }
            let total = if self.fault == "delete" && self.pass == 2 {
                9999
            } else {
                10000
            };
            let mut rows: Vec<_> = (start..end.min(total))
                .map(|i| row(k, &i.to_string()))
                .collect();
            if self.pass == 2 && start == 500 {
                match self.fault {
                    "copy" => rows[0].copies.push("different".into()),
                    "field" => rows[0].doc.year = Some(2001),
                    "duplicate" => rows[0] = row(k, "0"),
                    _ => (),
                }
            }
            Ok(Response::Page(Page { total, rows }))
        }
    }
    for fault in ["restart", "delete", "copy", "field", "duplicate"] {
        let mut src = ApiSource {
            api: Stream {
                pass: 0,
                restarted: false,
                fault,
            },
            page_size: 500,
        };
        let pair = InventoryPair::read(&mut src, &policy());
        if fault == "restart" {
            assert!(src.api.restarted);
            let pair = pair.unwrap();
            let (a, b) = pair.passes();
            assert!(std::ptr::eq(a, b));
            assert_eq!(a.rows.len(), 10000);
        } else {
            assert!(matches!(pair, Err(Error::Inventory | Error::Drift)))
        }
    }
}

#[test]
fn full_scan_backoff_respects_floor_and_retry_after() {
    struct Slow {
        now: Instant,
        starts: Vec<Instant>,
    }
    impl Api for Slow {
        fn now(&self) -> Instant {
            self.now
        }
        fn sleep(&mut self, d: Duration) {
            self.now += d
        }
        fn probe(&mut self, _: Instant) -> Result<(Scope, String)> {
            Ok((scope(), "fixed".into()))
        }
        fn descending(&mut self, _: Kind, _: usize, _: usize, _: Instant) -> Result<Response> {
            self.starts.push(self.now);
            match self.starts.len() {
                1 => self.now += Duration::from_millis(600),
                2 => return Ok(Response::RetryAfter(Duration::from_secs(2))),
                _ => (),
            }
            Ok(Response::Page(Page {
                total: 0,
                rows: vec![],
            }))
        }
    }
    let mut src = ApiSource {
        api: Slow {
            now: Instant::now(),
            starts: vec![],
        },
        page_size: 500,
    };
    src.scan(None).unwrap();
    let times = src.api.starts;
    assert_eq!(times.len(), 4);
    assert_eq!(times[1] - times[0], Duration::from_millis(640));
    assert_eq!(times[2] - times[1], Duration::from_secs(2));
    assert!(times[3] - times[2] >= Duration::from_millis(20));
}

#[test]
fn m6_private_edges_never_enter_a_public_document() {
    let mut p = policy();
    let mut m = isolation::M6 {
        decision: "A_modified_offline_only".into(),
        songs: Default::default(),
        artists: Default::default(),
        native_d_keys: Default::default(),
    };
    let mut rows = vec![];
    for (k, id, name) in [
        (Kind::Artist, "hidden", " "),
        (Kind::Song, "a", "Example secret:abcdef"),
        (Kind::Song, "b", "Example secret:ghijkl"),
    ] {
        let mut r = row(k, id);
        r.doc.name = name.into();
        let key = format!("api|1|{}|{id}", isolation::kind(k));
        let map = if k == Kind::Song {
            &mut m.songs
        } else {
            &mut m.artists
        };
        map.insert(
            hash(key.as_bytes()),
            hash(format!("{key}|{name}").as_bytes()),
        );
        rows.push(r);
    }
    let mut visible = row(Kind::Song, "public");
    visible.doc.edges.push(edge(Kind::Artist, "hidden"));
    rows.push(visible);
    p.m6 = Some(m);
    let mut src = Fake(rows);
    let pair = InventoryPair::read(&mut src, &p).unwrap();
    let cp = base(&pair, &p);
    assert_eq!(
        cp.rows
            .iter()
            .filter(|m| m.manual && m.public.is_none())
            .count(),
        3
    );
    assert_eq!(pair.passes().0.public().len(), 1);
    assert!(pair.passes().0.public()[0].edges.is_empty());
    assert!(cp
        .rows
        .iter()
        .any(|m| m.public.is_some() && m.source_edges.len() == 1));
    assert!(!String::from_utf8(encode(&cp).unwrap())
        .unwrap()
        .contains("Example"));
    assert!(matches!(
        isolation::project(&mut cp.rows.clone(), &p, true),
        Err(Error::Isolation("project.native_set", _))
    ));
    src.0.pop();
    src.0.remove(0);
    assert!(matches!(
        InventoryPair::read(&mut src, &p),
        Err(Error::Isolation("project.manual_count", _))
    ));
}

#[test]
fn http_success_is_start_to_start_even_after_throttle() {
    struct Remote {
        now: Instant,
        starts: Vec<Instant>,
        rtt: Duration,
    }
    impl Api for Remote {
        fn now(&self) -> Instant {
            self.now
        }
        fn sleep(&mut self, d: Duration) {
            self.now += d
        }
        fn probe(&mut self, _: Instant) -> Result<(Scope, String)> {
            Ok((scope(), "stable".into()))
        }
        fn descending(&mut self, _: Kind, _: usize, _: usize, _: Instant) -> Result<Response> {
            self.starts.push(self.now);
            if self.starts.len() == 2 {
                return Ok(Response::RetryAfter(Duration::from_secs(3)));
            }
            self.now += self.rtt;
            Ok(Response::Http200(Page {
                total: 0,
                rows: vec![],
            }))
        }
    }
    for ms in [5, 150, 600, 1500] {
        let mut source = ApiSource {
            api: Remote {
                now: Instant::now(),
                starts: vec![],
                rtt: Duration::from_millis(ms),
            },
            page_size: 500,
        };
        source.scan(None).unwrap();
        let starts = source.api.starts;
        let step = Duration::from_millis(ms.max(20));
        assert_eq!(starts.len(), 4);
        assert_eq!(starts[1] - starts[0], step);
        assert_eq!(starts[2] - starts[1], Duration::from_secs(3));
        assert_eq!(starts[3] - starts[2], step);
        assert_eq!(source.api.now - starts[3], step);
    }
}

#[test]
fn dangling_budget_is_per_source_kind_and_library_and_never_allows_cross_library() {
    let mut rows = vec![row(Kind::Artist, "present")];
    for i in 0..400 {
        let mut song = row(Kind::Song, &format!("s{i}"));
        song.doc.edges.push(edge(
            Kind::Artist,
            if i == 0 { "absent" } else { "present" },
        ));
        rows.push(song);
    }
    let mut src = Fake(rows);
    let p = policy();
    let pair = InventoryPair::read(&mut src, &p).unwrap();
    let public = pair.passes().0.public();
    assert!(public
        .iter()
        .find(|r| r.key.id == "s0")
        .unwrap()
        .edges
        .is_empty());
    let mut album = row(Kind::Album, "album");
    album.doc.edges.push(edge(Kind::Artist, "absent"));
    src.0.push(album);
    assert!(matches!(
        InventoryPair::read(&mut src, &p),
        Err(Error::MissingAlbumArtist)
    ));
    src.0.pop();
    src.0[1].doc.library = "2".into();
    assert!(matches!(
        InventoryPair::read(&mut src, &p),
        Err(Error::MissingSongArtist)
    ));
    src.0[1].doc.edges[0] = edge(Kind::Artist, "present");
    assert!(matches!(
        InventoryPair::read(&mut src, &p),
        Err(Error::CrossLibrary)
    ));
}

#[test]
fn m6_hidden_sources_with_unknown_targets_do_not_block_public_songs() {
    let mut m = isolation::M6 {
        decision: "A_modified_offline_only".into(),
        songs: Default::default(),
        artists: Default::default(),
        native_d_keys: Default::default(),
    };
    let mut rows = vec![];
    for (kind, id, name) in [
        (Kind::Artist, "blank", " "),
        (Kind::Song, "a", "Example secret:abcdef"),
        (Kind::Song, "b", "Example secret:ghijkl"),
    ] {
        let mut r = row(kind, id);
        r.doc.name = name.into();
        let key = format!("api|1|{}|{id}", isolation::kind(kind));
        let map = if kind == Kind::Song {
            r.doc.edges.push(edge(Kind::Album, "unknown"));
            &mut m.songs
        } else {
            &mut m.artists
        };
        map.insert(
            hash(key.as_bytes()),
            hash(format!("{key}|{name}").as_bytes()),
        );
        rows.push(r);
    }
    let mut native = row(Kind::Song, "native");
    native.doc.name = "\u{92}Hidden".into();
    native.doc.edges.push(edge(Kind::Artist, "unknown"));
    rows.push(native);
    let mut live = row(Kind::Song, "live");
    live.doc.edges.push(edge(Kind::Artist, "blank"));
    live.doc.edges.push(edge(Kind::Album, "visible"));
    rows.extend([live, row(Kind::Album, "visible")]);
    let pair = InventoryPair::read(
        &mut Fake(rows),
        &Policy {
            m6: Some(m),
            ..policy()
        },
    )
    .unwrap();
    let docs = pair.passes().0.public();
    assert_eq!(docs.len(), 2);
    assert_eq!(
        docs.iter().find(|d| d.key.id == "live").unwrap().edges,
        vec![edge(Kind::Album, "visible")]
    );
}

fn quarantined_album_source(library: &str, valid: usize) -> Fake {
    let mut album = row(Kind::Album, "D");
    album.doc.library = library.into();
    album.doc.name = "A \u{90}B".into();
    let mut rows = vec![row(Kind::Song, "probe"), album, row(Kind::Album, "valid")];
    for i in 0..valid {
        let mut song = row(Kind::Song, &format!("s{i}"));
        song.doc.edges.push(edge(Kind::Album, "valid"));
        rows.push(song);
    }
    Fake(rows)
}

#[test]
fn foreign_quarantined_album_rejects_inventory_and_delta_at_budget_boundary() {
    let p = policy();
    let mut src = quarantined_album_source("2", 199);
    let (cp, db) = setup(&mut src, &p);
    src.0[0].doc.edges.push(edge(Kind::Album, "D"));
    assert!(matches!(
        InventoryPair::read(&mut src, &p),
        Err(Error::CrossLibrary)
    ));
    assert_eq!(db.poll(&cp, &mut src, &p, 1), Err(Error::CrossLibrary));
}

#[test]
fn local_quarantined_album_is_filtered_even_with_zero_dangling_allowance() {
    let p = policy();
    let mut src = quarantined_album_source("1", 0);
    let (cp, db) = setup(&mut src, &p);
    src.0[0].doc.edges.push(edge(Kind::Album, "D"));
    let pair = InventoryPair::read(&mut src, &p).unwrap();
    let docs = pair.passes().0.public();
    let probe = docs.iter().find(|d| d.key.id == "probe").unwrap();
    assert!(probe.edges.is_empty());
    let stage = db.poll(&cp, &mut src, &p, 1).unwrap();
    assert!(stage.events.is_empty());
    assert_eq!(stage.checkpoint.signatures, cp.signatures);
}

#[test]
fn last_song_deletion_requires_inventory_but_storage_failure_does_not() {
    struct Broken;
    impl Source for Broken {
        fn scan(&mut self, lo: Option<i64>) -> Result<Scan> {
            assert!(lo.is_some(), "unexpected full scan");
            Err(Error::Storage)
        }
    }
    let p = policy();
    let a = row(Kind::Song, "a");
    let mut src = Fake(vec![a.clone()]);
    let (cp, db) = setup(&mut src, &p);
    assert_eq!(db.poll(&cp, &mut Broken, &p, 10), Err(Error::Storage));
    src.0.clear();
    assert_eq!(db.poll(&cp, &mut src, &p, 10), Err(Error::InventoryDue));
    let removed = BTreeSet::from([Identity::of(&a.doc)]);
    let change = db
        .inventory(&cp, &mut src, &p, 10, removed.clone())
        .unwrap();
    assert_eq!(change.removed, removed);
    assert!(change.checkpoint.rows.is_empty());
}
