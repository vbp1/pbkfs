use super::*;

#[test]
fn overflow_charges_budget_only_after_activation_and_releases_it() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let q = Queue::new(dir.path(), M, false)?;
    let data = Arc::new(vec![7; M as usize]);
    let slot = Slot::take(&q.memory, 48).unwrap();
    let records = Records::new("base", 2 * M, Codec::Lz4, q.budget.clone());
    let spill = q.send.lock().as_ref().unwrap().spill.clone();
    assert!(q.chunk(&spill, data.clone()).is_none());
    q.activate(&Arc::new(records))?;
    let Some(Chunk::Disk(rx)) = q.chunk(&spill, data.clone()) else {
        panic!("expected a spill")
    };
    let file = rx.recv().unwrap()?;
    assert_eq!(file.file.metadata()?.len(), M);
    assert_eq!(q.budget.available.load(Ordering::Acquire), 0);
    assert!(q.chunk(&spill, data).is_none());
    drop(file);
    assert_eq!(q.budget.available.load(Ordering::Acquire), M);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    drop(slot);
    drop(spill);
    q.cancel()
}
