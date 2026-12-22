use super::*;
use crate::backup::pg_basebackup::chain_tests::{fixture, refresh};
use parking_lot::Mutex;

const PAGE: usize = 8192;

#[test]
fn only_incremental_relations_require_a_cache() {
    for key in [
        "INCREMENTAL.config",
        "INCREMENTAL.20",
        "base/INCREMENTAL.20",
        "pg_wal/INCREMENTAL.20",
        "base/5/20",
    ] {
        assert!(!source::is_map(Path::new(key)), "{key}");
    }
    for key in [
        "base/5/INCREMENTAL.20_vm.1",
        "global/INCREMENTAL.20",
        ".pbkfs-spaces/99/PG_18_1/5/INCREMENTAL.20",
    ] {
        assert!(source::is_map(Path::new(key)), "{key}");
    }
}

#[derive(Debug)]
struct MapObject {
    bytes: Vec<u8>,
    reads: Mutex<Vec<(u64, usize)>>,
    fail: bool,
}

impl Storage for MapObject {
    fn size(&self) -> io::Result<u64> {
        Ok(self.bytes.len() as u64)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.reads.lock().push((offset, buf.len()));
        if self.fail {
            return Err(io::Error::other("injected GET failure"));
        }
        buf.copy_from_slice(&self.bytes[offset as usize..][..buf.len()]);
        Ok(buf.len())
    }
}

fn map(count: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    for value in [0xd3ae1f0d, count, 1].into_iter().chain(0..count) {
        bytes.extend(value.to_le_bytes());
    }
    if count > 0 {
        bytes.resize(bytes.len().next_multiple_of(PAGE), 0);
        bytes.resize(bytes.len() + count as usize * PAGE, 42);
    }
    bytes
}

// Validate a real fixture manifest, then serve the very same objects through
// the plain storage adapter. Count reads independently from PBKFS's metrics.
fn layer(
    maps: Vec<Vec<u8>>,
    diff: Option<&Path>,
    fail: Option<usize>,
) -> Result<(Chain, Vec<Arc<MapObject>>)> {
    let (_tmp, roots) = fixture(2);
    let mut archive = Archive {
        metadata: Some(Metadata::load("fixture", diff)?),
        ..Archive::default()
    };
    let mut objects = Vec::new();
    for (i, bytes) in maps.into_iter().enumerate() {
        let id = i + 1;
        let key = format!("base/5/INCREMENTAL.{id}");
        fs::write(roots[0].join(format!("base/5/{id}")), [1; PAGE])?;
        fs::write(roots[1].join(&key), &bytes)?;
        let object = Arc::new(MapObject {
            bytes,
            reads: Mutex::default(),
            fail: fail == Some(i),
        });
        archive.members.insert(
            key.clone().into(),
            Member {
                key: key.into(),
                offset: 0,
                size: object.size()?,
                prefix: Vec::new(),
                archive: Arc::new(Backing::Direct(object.clone())),
            },
        );
        objects.push(object);
    }
    refresh(&roots);
    let mut chain = Chain::load(&roots)?;
    chain.archives[1] = Some(archive);
    Ok((chain, objects))
}

#[test]
fn one_get_per_map_and_no_map_get_on_remount() -> Result<()> {
    let diff = tempfile::tempdir()?;
    let maps = || vec![map(0), map(1), map(2046)];
    let (chain, objects) = layer(maps(), None, None)?;
    let mut source = Source::new(chain)?;
    for (object, expected) in objects.iter().zip([12, PAGE, 2 * PAGE]) {
        assert_eq!(*object.reads.lock(), [(0, expected)]);
    }
    source.publish_caches(diff.path())?;
    let (chain, objects) = layer(maps(), Some(diff.path()), None)?;
    let source = Source::new(chain)?;
    assert!(objects.iter().all(|obj| obj.reads.lock().is_empty()));
    assert_eq!(
        source.read_range(Path::new("base/5/2"), 0, 24)?.unwrap(),
        [42; 24]
    );
    assert_eq!(*objects[1].reads.lock(), [(PAGE as u64, 24)]);
    Ok(())
}

#[test]
fn parallel_failure_or_invalid_map_rejects_the_layer() -> Result<()> {
    let (chain, _) = layer(vec![map(0); 32], None, Some(15))?;
    let err = Source::new(chain).unwrap_err();
    assert!(format!("{err:#}").contains("injected GET failure"));
    for (offset, bad) in [(0, 0), (4, 0), (8, u32::MAX), (12, u32::MAX), (16, 1)] {
        let mut data = map(1);
        data[offset..offset + 4].copy_from_slice(&bad.to_le_bytes());
        let (chain, _) = layer(vec![map(0), data], None, None)?;
        assert!(Source::new(chain).is_err());
    }
    for size in [11, 13, PAGE, 2 * PAGE - 1] {
        let (chain, objects) = layer(vec![vec![0; size]], None, None)?;
        assert!(Source::new(chain).is_err());
        assert!(objects[0].reads.lock().is_empty());
    }
    Ok(())
}

#[test]
fn full_metadata_cache_still_fetches_missing_maps() -> Result<()> {
    let diff = tempfile::tempdir()?;
    let cache = Metadata::load("fixture", None)?;
    let path = diff.path().join(&cache.name);
    // Two 8 MiB entries exceed 16 MiB once record headers are included.
    let mut bytes = vec![0; 8 << 20];
    for key in ["first", "second"] {
        cache.read(key, 0, &mut bytes, |out| {
            out.fill(42);
            Ok(())
        })?;
    }
    cache.publish(diff.path())?;
    assert!(fs::metadata(path)?.len() <= (16 << 20) + 32);
    let cache = Metadata::load("fixture", Some(diff.path()))?;
    bytes.fill(0);
    cache.read("first", 0, &mut bytes, |_| panic!("lost cached map"))?;
    assert!(bytes.iter().all(|&b| b == 42));
    cache.read("second", 0, &mut bytes, |out| {
        out.fill(13);
        Ok(())
    })?;
    assert!(bytes.iter().all(|&b| b == 13));
    Ok(())
}
