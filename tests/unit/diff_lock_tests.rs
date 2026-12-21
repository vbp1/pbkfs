use super::DiffDir;

#[test]
fn dropping_guard_releases_lock_even_with_a_duplicate_fd() -> crate::Result<()> {
    let root = tempfile::tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let held = diff.lock()?;
    // Model a concurrent fork before exec closes the inherited descriptor.
    let inherited = held.directory.try_clone()?;
    assert!(diff.lock().is_err());
    drop(held);

    let next = diff.lock()?;
    drop(inherited);
    assert!(diff.lock().is_err());
    drop(next);
    Ok(())
}
