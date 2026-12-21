//! Versioned diff ownership and lock management.

pub mod lock;
pub(crate) mod paths;

pub use lock::{
    paths_match, Binding, BindingHeader, BindingRecord, BindingState, DiffDir, LockMarker,
    LockedDiff, NativeBinding, NativeSource, BINDING_FILE, LOCK_FILE,
};
