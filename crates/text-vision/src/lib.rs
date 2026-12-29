//! Concise text context for the visible window of an explicitly authorized app.
//!
//! An [`Observer`] keeps the latest view of the desktop ready in the background. A caller takes
//! that view when it needs one, reports what a model received, and reports when actions ran, so
//! the next view is fresh and marks what changed. Nothing here waits for a model, writes to
//! disk, logs or uses the network.
//!
//! Every step fails closed. No view is returned unless its app and window are authorized and
//! still current, its text is known to be visible, and it is newer than the last action.
//!
//! Host software supplies a [`Source`]. On macOS, [`MacDesktop`] reads the accessibility tree.

mod context;
mod filter;
#[cfg(target_os = "macos")]
mod macos;
mod model;
mod observer;

pub use context::{Context, Request, Viewport};
#[cfg(target_os = "macos")]
pub use macos::MacDesktop;
pub use model::{
    AppGrant, Capture, Content, Element, Rect, Role, Scope, Source, Unavailable,
};
pub use observer::{Live, Observer};
