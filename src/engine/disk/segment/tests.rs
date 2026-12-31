use std::sync::atomic::{AtomicBool, AtomicU8};

use super::*;
use crate::engine::QueryCancellation;
use crate::engine::{Db, DbConfig, WriteBatch};
use crate::model::LabelSet;

// One unlabelled series with the sample (42, 1.5). Both CRCs are fixed independently
// of the encoder so a change to the wire format requires an explicit decision.
const GOLDEN: &[u8] = &[
    0x74, 0x73, 0x64, 0x62, 0x36, 0x37, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 44, 0, 0, 0, 0, 0, 0, 0,
    0xf4, 0x2a, 0x0b, 0x99, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 42, 0, 0,
    0, 0, 0, 0, 0, 72, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0x8c, 0xcc, 0x34, 0x65, 42, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f,
];

fn open(dir: &Path) -> Db {
    Db::open(DbConfig::builder(dir).build().unwrap()).unwrap()
}

fn samples(n: u64) -> Vec<Sample> {
    (0..n).map(|t| Sample::new(t, t as f64)).collect()
}

fn segment_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("segment-{number:020}.seg"))
}

#[test]
fn v1_layout_is_stable() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.write(WriteBatch {
        series: vec![(
            LabelSet::from_pairs([]).unwrap(),
            vec![Sample::new(42, 1.5)],
        )],
    })
    .unwrap();
    db.flush().unwrap();
    assert_eq!(fs::read(segment_path(dir.path(), 0)).unwrap(), GOLDEN);
    let metrics = db.metric_snapshot();
    for metric in [Metric::SegmentBytes, Metric::SegmentWrittenBytes] {
        assert_eq!(metrics[metric as usize], Some(GOLDEN.len() as f64));
    }
}

#[test]
fn restart_preserves_bits_and_labels_across_block_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut batch = WriteBatch { series: Vec::new() };
    for n in [1, 1024, 1025] {
        let labels = LabelSet::from_pairs([("węzeł", n.to_string().as_str())]).unwrap();
        let mut data = samples(n);
        data[0].value = -0.0;
        if n > 1 {
            data[1].value = f64::INFINITY;
            data[2].value = f64::from_bits(0x7ff8_0000_1234_5678);
        }
        batch.series.push((labels, data));
    }
    db.write(batch.clone()).unwrap();
    db.flush().unwrap();
    drop(db);
    let db = open(dir.path());
    let result = db
        .query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
        .unwrap()
        .collect()
        .unwrap();

    assert_eq!(result.len(), 3);
    for (labels, expected) in batch.series {
        let actual = &result.iter().find(|r| *r.labels == labels).unwrap().samples;
        assert_eq!(actual.len(), expected.len());
        for (a, b) in actual.iter().zip(expected) {
            assert_eq!(a.timestamp, b.timestamp);
            assert_eq!(a.value.to_bits(), b.value.to_bits());
        }
    }
}

fn context(max: usize, cancelled: bool) -> QueryContext {
    let cancellation = QueryCancellation::new(
        Arc::new(AtomicBool::new(cancelled)),
        Arc::new(AtomicU8::new(0)),
    );
    QueryContext::new(cancellation, max)
}

#[test]
fn query_only_reads_intersecting_blocks_and_charges_returned_samples() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let a = LabelSet::from_pairs([("host", "a")]).unwrap();
    let b = LabelSet::from_pairs([("host", "b")]).unwrap();
    db.write(WriteBatch {
        series: vec![(a, samples(2049)), (b, samples(2049))],
    })
    .unwrap();
    db.flush().unwrap();
    drop(db);
    let db = open(dir.path());
    let reads = || {
        let snapshot = db.metric_snapshot();
        (
            snapshot[Metric::SegmentReads as usize].unwrap() as u64,
            snapshot[Metric::SegmentReadBytes as usize].unwrap() as u64,
        )
    };
    let matchers = [crate::model::Matcher::new(
        "host",
        "a",
        crate::model::MatcherOperator::Equal,
    )];
    let query = |start, end, ctx: &QueryContext| {
        db.query(&matchers, TimeRange::new(start, end), ctx)
            .and_then(|cursor| cursor.collect())
    };

    assert!(
        query(2049, 3000, &context(1, false)).unwrap()[0]
            .samples
            .is_empty()
    );
    assert_eq!(reads(), (0, 0));
    assert!(matches!(
        query(0, 2048, &context(1, true)),
        Err(QueryError::Cancelled(_))
    ));
    assert_eq!(reads(), (0, 0));
    let result = query(1024, 1024, &context(1, false)).unwrap();
    assert_eq!(result[0].samples, [Sample::new(1024, 1024.0)]);
    assert_eq!(reads(), (1, 16384));
    let result = query(1023, 1024, &context(2, false)).unwrap();
    assert_eq!(
        result[0].samples,
        [Sample::new(1023, 1023.0), Sample::new(1024, 1024.0)]
    );
    assert_eq!(reads(), (2, 3 * 16384));
    assert!(matches!(
        query(1023, 1024, &context(1, false)),
        Err(QueryError::TooManySamples(_))
    ));

    let path = segment_path(dir.path(), 0);
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&path, bytes).unwrap();
    query(0, 2048, &context(2049, false)).unwrap();
    assert!(matches!(
        db.query(&[], TimeRange::new(2048, 2048), &QueryContext::unlimited())
            .and_then(|cursor| cursor.collect()),
        Err(QueryError::Storage(StorageError::CorruptSegment(_)))
    ));
}

#[test]
fn sparse_series_use_only_matching_files_before_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    let a = LabelSet::from_pairs([("host", "a")]).unwrap();
    let b = LabelSet::from_pairs([("host", "b")]).unwrap();
    let series_a = index.encode(&a);
    let series_b = index.encode(&b);
    let batch = |series: &Arc<Series>, t| (Arc::clone(series), vec![Sample::new(t, t as f64)]);

    // Time ranges overlap across files, but are strictly ordered per series.
    store
        .flush(&[batch(&series_a, 10), batch(&series_b, 100)])
        .unwrap();
    store.flush(&[batch(&series_b, 110)]).unwrap();
    store
        .flush(&[batch(&series_a, 30), batch(&series_b, 120)])
        .unwrap();
    store.flush(&[batch(&series_a, 40)]).unwrap();

    let check = |store: &SegmentStore, index: &Index| {
        let ids = [index.id_for(&b).unwrap(), index.id_for(&a).unwrap()];
        let ctx = QueryContext::unlimited();
        let gap = store
            .plan_reads(&ids, TimeRange::new(11, 29), &ctx)
            .unwrap();
        assert!(gap.is_empty());

        let range = TimeRange::new(30, 120);
        let plan = store.plan_reads(&ids, range, &ctx).unwrap();
        assert_eq!(
            plan.keys().copied().collect::<Vec<_>>(),
            [0, 1, 2, 3].map(SegmentId)
        );
        assert_eq!(plan[&SegmentId(0)].len(), 1);
        assert_eq!(plan[&SegmentId(0)][0].0, ids[0]);
        assert_eq!(plan[&SegmentId(2)].len(), 2);

        let result = store.read(&ids, range, &context(5, false)).unwrap();
        let times = |id| result[&id].iter().map(|s| s.timestamp).collect::<Vec<_>>();
        assert_eq!(times(ids[0]), [100, 110, 120]);
        assert_eq!(times(ids[1]), [30, 40]);
        assert!(matches!(
            store.read(&ids, range, &context(4, false)),
            Err(QueryError::TooManySamples(_))
        ));
        let recent = store
            .plan_reads(&ids[1..], TimeRange::new(40, 40), &ctx)
            .unwrap();
        assert_eq!(recent.keys().copied().collect::<Vec<_>>(), [SegmentId(3)]);
    };
    check(&store, &index);
    drop(store);
    let mut index = Index::new();
    index.encode(&b);
    let (store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    check(&store, &index);
}

#[test]
fn retention_removes_sparse_segments_by_sample_time_and_preserves_read_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    let labels = LabelSet::from_pairs([("host", "a")]).unwrap();
    let a = index.encode(&labels);
    let b = index.encode(&LabelSet::from_pairs([("host", "b")]).unwrap());
    let batch = |series: &Arc<Series>, t| (Arc::clone(series), vec![Sample::new(t, t as f64)]);
    store.flush(&[batch(&a, 100), batch(&b, 10)]).unwrap();
    store.flush(&[batch(&b, 20)]).unwrap();
    store.flush(&[batch(&a, 200)]).unwrap();
    store.flush(&[batch(&b, 30)]).unwrap();
    assert!(store.expire_before(100).is_empty());
    for number in [0, 2] {
        assert!(segment_path(dir.path(), number).exists());
    }
    for number in [1, 3] {
        assert!(!segment_path(dir.path(), number).exists());
    }
    store.flush(&[batch(&a, 300)]).unwrap();
    assert!(segment_path(dir.path(), 4).exists());

    let check = |store: &SegmentStore, id| {
        let rows = store
            .read(&[id], TimeRange::new(0, 300), &context(3, false))
            .unwrap();
        assert_eq!(
            rows[&id].iter().map(|s| s.timestamp).collect::<Vec<_>>(),
            [100, 200, 300]
        );
    };
    check(&store, a.id);
    drop(store);
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    check(&store, index.id_for(&labels).unwrap());
    store.expire_before(300);
    assert_eq!(store.segments.len(), 1);
    store.expire_before(301);
    assert!(store.segments.is_empty());
    assert!(store.by_series.is_empty());
    store.flush(&[batch(&a, 400)]).unwrap();
    assert!(segment_path(dir.path(), 5).exists());
}

#[test]
fn retention_expires_tied_segments_together_and_keeps_the_cutoff_inclusive() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    let a = index.encode(&LabelSet::from_pairs([("host", "a")]).unwrap());
    let b = index.encode(&LabelSet::from_pairs([("host", "b")]).unwrap());
    let batch = |series: &Arc<Series>, t| (Arc::clone(series), vec![Sample::new(t, 1.0)]);
    store.flush(&[batch(&a, 10)]).unwrap();
    store.flush(&[batch(&b, 10)]).unwrap();
    store.flush(&[batch(&a, 11)]).unwrap();

    store.expire_before(10);
    assert_eq!(store.segments.len(), 3);
    assert_eq!(store.expire_before(11), HashSet::from([b.id]));
    assert_eq!(store.by_max_timestamp, BTreeSet::from([(11, SegmentId(2))]));
    assert_eq!(store.segments.len(), 1);
    assert!(!store.by_series.contains_key(&b.id));
    assert_eq!(store.by_series[&a.id].len(), 1);
    assert_eq!(store.by_series[&a.id][0].id, SegmentId(2));
}

#[test]
fn retention_retries_failed_deletions_and_preserves_surviving_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    let series = index.encode(&LabelSet::from_pairs([]).unwrap());
    for t in [10, 20] {
        store
            .flush(&[(series.clone(), vec![Sample::new(t, 1.0)])])
            .unwrap();
    }
    let path = segment_path(dir.path(), 0);
    let saved = dir.path().join("saved");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(store.expire_before(21).is_empty());
    assert_eq!(store.by_max_timestamp, BTreeSet::from([(10, SegmentId(0))]));
    assert_eq!(store.by_series[&series.id].len(), 1);
    assert_eq!(store.by_series[&series.id][0].id, SegmentId(0));
    assert!(!segment_path(dir.path(), 1).exists());
    fs::remove_dir(&path).unwrap();
    fs::rename(&saved, &path).unwrap();
    let rows = store
        .read(&[series.id], TimeRange::new(0, 20), &context(1, false))
        .unwrap();
    assert_eq!(rows[&series.id], [Sample::new(10, 1.0)]);
    // Break the directory sync after the last removal, then retry with no files left.
    let original_dir = store.dir.clone();
    store.dir = dir.path().join("missing");
    assert_eq!(store.expire_before(21), HashSet::from([series.id]));
    assert!(store.by_max_timestamp.is_empty());
    assert!(store.segments.is_empty());
    assert!(store.by_series.is_empty());
    assert!(!path.exists());
    assert!(store.pending_dir_sync);
    store.dir = original_dir;
    store.expire_before(21);
    assert!(!store.pending_dir_sync);
}

fn assert_corrupt(data: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    let path = segment_path(dir.path(), 0);
    fs::write(&path, data).unwrap();
    let result = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut Index::new(),
        Arc::default(),
    );
    assert!(
        matches!(result, Err(StorageError::CorruptSegment(reason)) if reason.contains("segment-"))
    );
}

fn fix_metadata_crc(data: &mut [u8]) {
    let len = u64::from_le_bytes(data[16..24].try_into().unwrap()) as usize;
    let mut crc = crc32fast::Hasher::new();
    crc.update(&data[..24]);
    crc.update(&data[28..28 + len]);
    data[24..28].copy_from_slice(&crc.finalize().to_le_bytes());
}

#[test]
fn open_rejects_bad_header_directory_and_blocks() {
    assert_corrupt(br#"MiNItsDB............{"series":[]}"#);
    for len in [0, 27, 71, 87] {
        assert_corrupt(&GOLDEN[..len]);
    }
    for offset in [0, 8, 12, 24, 28, 71, 87] {
        let mut data = GOLDEN.to_vec();
        data[offset] ^= 1;
        assert_corrupt(&data);
    }
    let mut data = GOLDEN.to_vec();
    data[16..24].fill(0xff);
    assert_corrupt(&data);
    let mut data = GOLDEN.to_vec();
    data.push(0);
    assert_corrupt(&data);

    // Recompute the metadata CRC to reach structural checks past the checksum.
    for (offset, value) in [
        (12, 2),
        (36, 0),
        (40, 41),
        (48, 43),
        (56, 71),
        (56, 73),
        (64, 0),
        (64, 1025),
    ] {
        let mut data = GOLDEN.to_vec();
        data[offset..offset + 4].copy_from_slice(&u32::to_le_bytes(value));
        fix_metadata_crc(&mut data);
        assert_corrupt(&data);
    }
    let mut data = GOLDEN.to_vec();
    data[56..64].fill(0xff);
    fix_metadata_crc(&mut data);
    assert_corrupt(&data);
}

#[test]
fn open_checks_timestamps_even_with_valid_checksums() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.write(WriteBatch {
        series: vec![(LabelSet::from_pairs([]).unwrap(), samples(1025))],
    })
    .unwrap();
    db.flush().unwrap();
    drop(db);
    let path = segment_path(dir.path(), 0);
    let original = fs::read(&path).unwrap();
    // Two descriptors at 40 and 72, samples start at 104.
    for (descriptor, start, end, sample) in [
        (40, 104, 104 + 16384, 1),
        (72, 104 + 16384, original.len(), 0),
    ] {
        let mut data = original.clone();
        let pos = start + sample * 16;
        data[pos..pos + 8].fill(0);
        if descriptor == 72 {
            data[72..88].fill(0);
        }
        let crc = crc32fast::hash(&data[start..end]);
        data[descriptor + 28..descriptor + 32].copy_from_slice(&crc.to_le_bytes());
        fix_metadata_crc(&mut data);
        assert_corrupt(&data);
    }
    fs::write(segment_path(dir.path(), 1), original).unwrap();
    assert!(matches!(
        SegmentStore::open(
            SegmentStoreConfig::builder(dir.path()).build(),
            &mut Index::new(),
            Arc::default()
        ),
        Err(StorageError::CorruptSegment(_))
    ));
}

#[test]
fn discovery_rejects_malformed_committed_names_and_ignores_temporary_files() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("segment-bad.tmp"), b"unfinished").unwrap();
    fs::write(segment_path(dir.path(), 12), GOLDEN).unwrap();
    fs::write(segment_path(dir.path(), 2), GOLDEN).unwrap();
    assert_eq!(
        discover_segments(dir.path()).unwrap(),
        [
            (SegmentId(2), segment_path(dir.path(), 2)),
            (SegmentId(12), segment_path(dir.path(), 12)),
        ]
    );
    for name in [
        "segment-bad.seg",
        "segment-4.seg",
        "segment-18446744073709551616.seg",
    ] {
        let path = dir.path().join(name);
        fs::write(&path, GOLDEN).unwrap();
        assert!(matches!(
            discover_segments(dir.path()),
            Err(StorageError::CorruptSegment(reason)) if reason == path.display().to_string()
        ));
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn empty_and_invalid_batches_do_not_publish_a_segment() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    let series = index.encode(&LabelSet::from_pairs([]).unwrap());
    store.flush(&[]).unwrap();
    for batch in [
        vec![(series.clone(), Vec::new())],
        vec![(series.clone(), samples(1)), (series.clone(), samples(2))],
    ] {
        assert!(matches!(
            store.flush(&batch),
            Err(StorageError::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput
                && e.to_string() == "empty or duplicate series in segment"
        ));
    }
    assert!(store.segments.is_empty());
    assert_eq!(store.next_id, SegmentId(0));
    assert!(!segment_path(dir.path(), 0).with_extension("tmp").exists());
    assert!(!segment_path(dir.path(), 0).exists());
}

#[test]
fn inclusive_queries_distinguish_gaps_within_and_between_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::new();
    let (mut store, _) = SegmentStore::open(
        SegmentStoreConfig::builder(dir.path()).build(),
        &mut index,
        Arc::default(),
    )
    .unwrap();
    let series = index.encode(&LabelSet::from_pairs([]).unwrap());
    let ids = [series.id];
    let data = (0..1025).map(|t| Sample::new(2 * t, 1.0)).collect();
    store.flush(&[(series, data)]).unwrap();

    // A block spans the gap at 1, so the query verifies it and returns an empty series.
    let inside = store
        .read(&ids, TimeRange::new(1, 1), &context(0, false))
        .unwrap();
    assert!(inside[&ids[0]].is_empty());

    // The gap at 2047 falls between two blocks, so there is no series to read.
    let between = store
        .read(&ids, TimeRange::new(2047, 2047), &context(0, false))
        .unwrap();
    assert!(between.is_empty());

    let both = store
        .read(&ids, TimeRange::new(2046, 2048), &context(2, false))
        .unwrap();
    assert_eq!(
        both[&ids[0]],
        [Sample::new(2046, 1.0), Sample::new(2048, 1.0)]
    );
}
