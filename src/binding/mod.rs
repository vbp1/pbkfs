//! Versioned diff ownership and lock management.

pub(crate) mod enterprise;
pub use enterprise::{EnterpriseBinding, EnterpriseIdentity};
pub mod lock;
pub(crate) mod paths;

pub use lock::{
    paths_match, Binding, BindingHeader, BindingRecord, BindingState, DiffDir, LockMarker,
    LockedDiff, NativeBinding, NativeSource, BINDING_FILE, LOCK_FILE,
};
