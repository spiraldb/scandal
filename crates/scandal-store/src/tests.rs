#![allow(clippy::unwrap_used, reason = "Fail on unexpected fixture errors.")]
use super::*;
use vortex::VortexSessionDefault;

#[test]
fn local_validation_waits_for_the_blocking_pool() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("open.parquet");
        std::fs::write(&path, [1]).unwrap();
        let files = Files::open(vec![Location::Path(path.clone())])
            .await
            .unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            wait.recv().unwrap()
        });
        ready.await.unwrap();
        let check = files.validate(None);
        tokio::pin!(check);
        assert!(futures::poll!(&mut check).is_pending());
        std::fs::write(path, [1, 2]).unwrap();
        release.send(()).unwrap();
        busy.await.unwrap();
        assert!(
            check
                .await
                .unwrap_err()
                .to_string()
                .contains("open.parquet")
        );
    });
}

#[cfg(test)]
#[tokio::test]
async fn reopening_checks_the_identity_before_returning_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"one").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let span = Span {
        object: 0,
        offset: 0,
        len: 3,
    };
    let mut reader = LocalReader::default();
    files.read_local(span, &mut reader).unwrap();
    std::fs::rename(&path, dir.path().join("old")).unwrap();
    std::fs::write(&path, b"two").unwrap();
    // Equal ordinals in two binds must never share a handle.
    let fresh = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    assert_eq!(
        fresh.read_local(span, &mut reader).unwrap().as_slice(),
        b"two"
    );
    let error = files.read(span).await.unwrap_err();
    assert!(error.to_string().contains("file.parquet"), "{error}");
    std::fs::remove_file(path).unwrap();
    assert!(
        files
            .read(span)
            .await
            .unwrap_err()
            .to_string()
            .contains("file.parquet")
    );
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn idle_directory_entries_hold_no_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    let locations = (0..3000u32)
        .map(|i| {
            let path = dir.path().join(format!("{i}.parquet"));
            std::fs::write(&path, i.to_le_bytes()).unwrap();
            Location::Path(path)
        })
        .collect();
    let files = Files::open(locations).await.unwrap();
    let count = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|f| std::fs::read_link(f.ok()?.path()).ok())
            .filter(|p| p.starts_with(dir.path()))
            .count()
    };
    let mut readers = std::array::from_fn::<_, 4, _>(|_| LocalReader::default());
    for object in 0..3000 {
        let span = Span {
            object,
            offset: 0,
            len: 4,
        };
        let reader = &mut readers[object as usize % 4];
        let bytes = files.read_local(span, reader).unwrap();
        assert_eq!(bytes.as_slice(), object.to_le_bytes());
    }
    assert_eq!(count(), 4);
    drop(readers);
    assert_eq!(count(), 0);
    assert_eq!(files.io().0, 3000);
}

#[cfg(test)]
#[test]
fn local_io_without_a_runtime_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outside.parquet");
    std::fs::write(&path, b"a").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let files = runtime
        .block_on(Files::open(vec![Location::Path(path)]))
        .unwrap();
    let error = futures::executor::block_on(files.validate(None)).unwrap_err();
    assert!(error.to_string().contains("Tokio"));
}

#[cfg(test)]
#[tokio::test]
async fn consecutive_reads_keep_the_descriptor_and_detect_in_place_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"abc").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let mut reader = LocalReader::default();
    let span = Span {
        object: 0,
        offset: 0,
        len: 1,
    };
    files.read_local(span, &mut reader).unwrap();
    files.read_local(span, &mut reader).unwrap();
    std::fs::write(path, b"abcd").unwrap();
    let error = files.read_local(span, &mut reader).unwrap_err();
    assert!(error.to_string().contains("changed"), "{error}");
    assert!(reader.lend().is_none());
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn a_short_inline_read_resumes_on_the_same_descriptor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"abcd").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let mut reader = LocalReader::default();
    let span = Span {
        object: 0,
        offset: 0,
        len: 4,
    };
    assert!(files.try_local(span, &mut reader, false).unwrap().is_none());
    assert!(reader.lend().is_none());
    files.read_local(span, &mut reader).unwrap();
    let mut buf = ByteBufferMut::zeroed_aligned(2, Alignment::none());
    // Distinguish a resumed prefix from a repeated read.
    buf.as_mut_slice()[..2].copy_from_slice(b"AB");
    let (mut local, _) = Local::open(&files, &files.0.locations[0]).unwrap();
    local.partial = Some((span, buf.clone()));
    assert_eq!(
        local.read(&files, span, true).unwrap().unwrap().as_slice(),
        b"ABcd"
    );
    local.partial = Some((span, buf));
    let other = Span {
        offset: 1,
        len: 3,
        ..span
    };
    assert_eq!(
        local.read(&files, other, true).unwrap().unwrap().as_slice(),
        b"bcd"
    );
    if let Some(mut inline) = reader.lend() {
        std::fs::write(path, b"abcde").unwrap();
        let result = files
            .try_local(span, &mut inline, false)
            .and_then(|hit| hit.map_or_else(|| files.read_local(span, &mut inline), Ok));
        assert!(result.unwrap_err().to_string().contains("changed"));
    }
}

#[cfg(test)]
#[tokio::test]
async fn truncation_on_a_held_handle_reports_the_revision_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("truncate.parquet");
    std::fs::write(&path, b"1234").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let span = Span {
        object: 0,
        offset: 0,
        len: 4,
    };
    let mut reader = LocalReader::default();
    files.read_local(span, &mut reader).unwrap();
    File::create(path).unwrap();
    let error = files.read_local(span, &mut reader).unwrap_err();
    assert!(error.to_string().contains("changed since bind"), "{error}");
}

#[test]
fn weak_validators_never_identify_reusable_bytes() {
    let revision = |tag: &str, version: Option<&str>| {
        Version::Store(ObjectMeta {
            location: "one.parquet".into(),
            last_modified: Default::default(),
            size: 100,
            e_tag: Some(tag.into()),
            version: version.map(str::to_owned),
        })
        .revision()
    };
    for tag in ["", " ", "*", " W/\"weak\""] {
        assert!(revision(tag, None).is_empty());
    }
    assert!(!revision("strong", None).is_empty());
    assert_ne!(revision("*", Some("a")), revision("*", Some("b")));
}

#[cfg(all(test, unix))]
#[test]
fn both_local_clocks_must_have_advanced() {
    let old = std::time::UNIX_EPOCH;
    let now = std::time::SystemTime::now();
    let version = |mtime, ctime: std::time::SystemTime| {
        let t = ctime.duration_since(old).unwrap();
        Version::Local(1, mtime, [1, 1, t.as_secs(), t.subsec_nanos().into()]).revision()
    };
    assert!(version(now, old).is_empty());
    assert!(version(old, now).is_empty());
    assert!(!version(old, old).is_empty());
}

#[cfg(test)]
#[test]
fn a_bind_takes_no_credit_in_the_pool_queue() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.parquet");
        std::fs::write(&path, [3]).unwrap();
        let url = ObjectUrl::new(
            Url::parse("memory://bucket/input.parquet").unwrap(),
            "input.parquet".into(),
        );
        let store = Arc::new(object_store::memory::InMemory::new());
        store.put(url.prefix(), vec![4].into()).await.unwrap();
        let files = Files::open(vec![Location::Path(path), Location::Object(store, url)])
            .await
            .unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.await.unwrap();
        let bank = Memory::new(2);
        let byte = |object| Span {
            object,
            offset: 0,
            len: 1,
        };
        let root = Cell::read((byte(0), byte(1)), |(a, b)| {
            Ok(scandal::plan::Step::Ready(a[0] + b[0], 1))
        });
        let load = Load::with_bank(
            &root,
            &VortexSession::default(),
            &[],
            Arc::clone(&bank),
            || {},
        );
        let bind = files.bind_load(load, Arc::new(Notify::new()));
        tokio::pin!(bind);
        assert!(futures::poll!(&mut bind).is_pending());
        assert_eq!(bank.drawn(), 0);
        release.send(()).unwrap();
        busy.await.unwrap();
        assert_eq!(*bind.await.unwrap(), 7);
        assert_eq!(bank.drawn(), 0);
    });
}

#[cfg(test)]
#[test]
fn a_dropped_bind_stops_between_local_reads() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.parquet");
        std::fs::write(&path, [3, 4]).unwrap();
        let files = Files::open(vec![Location::Path(path)]).await.unwrap();
        let bank = Memory::new(2);
        let first = Span {
            object: 0,
            offset: 0,
            len: 1,
        };
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let pause = parking_lot::Mutex::new(Some((started, wait)));
        let root = Cell::read(vec![first], move |parts| {
            if let Some((started, wait)) = pause.lock().take() {
                started.send(()).unwrap();
                wait.recv().unwrap();
                return Ok(scandal::plan::Step::More(vec![Span { offset: 1, ..first }]));
            }
            Ok(scandal::plan::Step::Ready(parts.len(), 1))
        });
        let load = Load::with_bank(
            &root,
            &VortexSession::default(),
            &[],
            Arc::clone(&bank),
            || {},
        );
        let mut bind = Box::pin(files.bind_load(load, Arc::new(Notify::new())));
        assert!(futures::poll!(&mut bind).is_pending());
        ready.await.unwrap();
        let reads = files.io();
        drop(bind);
        release.send(()).unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert_eq!(files.io(), reads);
        assert_eq!(bank.drawn(), 0);
    });
}

#[cfg(test)]
#[test]
fn a_pending_bind_observes_runtime_shutdown() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    };
    let a = runtime();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.parquet");
    std::fs::write(&path, [3]).unwrap();
    let files = a.block_on(Files::open(vec![Location::Path(path)])).unwrap();
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut bind = Box::pin(files.drive(async move {
        started.send(()).unwrap();
        std::future::pending::<VortexResult<()>>().await
    }));
    a.block_on(async {
        assert!(futures::poll!(&mut bind).is_pending());
        ready.await.unwrap();
    });
    drop(a);
    runtime().block_on(async {
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), bind)
                .await
                .unwrap()
                .is_err()
        );
    });
}

#[test]
fn positions_do_not_cross_tables_in_one_file() {
    let token = |key: &str, name: &str| {
        let files = Files::new(
            vec![Location::Path("one.db".into())],
            Store::new(usize::MAX),
            Some((
                defaults().named("parquet").unwrap(),
                Options::from([(key.into(), name.into())]),
            )),
            defaults(),
            BufferAllocatorRef::static_ref().clone(),
        )
        .unwrap();
        files
            .0
            .pin(0, Version::Local(42, std::time::UNIX_EPOCH, [0; 4]))
            .unwrap();
        files.0.position_revision(|_| vec![1]).unwrap()
    };
    assert_ne!(token("table", "t1"), token("table", "t2"));
    assert_ne!(token("a", "x"), token("b", "x"));
}
