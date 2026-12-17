use super::PAGE_SIZE;
use crate::fs::overlay::Overlay;
use std::{cell::Cell, fs, path::Path, sync::mpsc, thread, time::Duration};
use tempfile::tempdir;

// Pause only the writer in this test, not other threads creating delta files.
thread_local! {
    static BEFORE_HEADER: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
}

pub(super) fn before_full_header() {
    if let Some(hook) = BEFORE_HEADER.with(Cell::take) {
        hook();
    }
}

#[test]
fn read_during_first_full_header_creation() -> crate::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402.293");
    let file = base.path().join(rel);
    fs::create_dir_all(file.parent().unwrap())?;
    let original = vec![7u8; 8 * PAGE_SIZE];
    fs::write(&file, &original)?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let (patch, full) = overlay.delta_paths(rel);
    let (created, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let timeout = Duration::from_secs(10);
    let page = [0x55; PAGE_SIZE];

    let during = thread::scope(|scope| -> crate::Result<_> {
        let view = &overlay;
        let writer = scope.spawn(move || {
            BEFORE_HEADER.with(|hook| {
                hook.set(Some(Box::new(move || {
                    created.send(()).unwrap();
                    paused.recv_timeout(timeout).expect("reader did not finish");
                })));
            });
            view.write_at(rel, 0, &page)
        });
        ready.recv_timeout(timeout)?;
        assert!(fs::metadata(&patch)?.len() > 0);
        assert_eq!(fs::metadata(&full)?.len(), 0);
        let read = overlay.read_range(rel, 0, original.len());
        resume.send(())?;
        writer.join().unwrap()?;
        read
    })?;
    assert_eq!(during.as_deref(), Some(original.as_slice()));
    let mut expected = original;
    expected[..PAGE_SIZE].copy_from_slice(&page);
    for view in [overlay, Overlay::new(base.path(), diff.path())?] {
        let after = view.read_range(rel, 0, expected.len())?.unwrap();
        assert_eq!(after, expected);
    }
    Ok(())
}
