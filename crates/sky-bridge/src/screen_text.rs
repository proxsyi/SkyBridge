//! Lets a managed profile read text from apps the user named, on this desktop only.
use super::Generation;
use std::sync::Arc;
use std::time::Instant;
use text_vision::{AppGrant, Capture, MacDesktop, Scope, Source, Unavailable};

/// `None` unless both settings are present and valid. Consent names one exact profile URL, so
/// it never carries over to another port, model or protocol.
pub(super) fn requested(profile: &str, generation: &Arc<Generation>) -> Option<Arc<dyn Source>> {
    let url = std::env::var_os("SKY_BRIDGE_TEXT_VISION_PROFILE_URL")?;
    if url != profile {
        tracing::warn!("text vision stays off: its URL does not match the saved profile");
        return None;
    }
    let desktop = std::env::var("SKY_BRIDGE_TEXT_VISION_APPS")
        .ok()
        .and_then(|apps| AppGrant::parse_list(&apps))
        .and_then(MacDesktop::new);
    let Some(desktop) = desktop else {
        tracing::warn!("text vision stays off: SKY_BRIDGE_TEXT_VISION_APPS is missing or invalid");
        return None;
    };
    Some(Arc::new(Managed {
        generation: generation.clone(),
        desktop,
    }))
}

/// Ends with the profile, even if a session is still closing.
struct Managed {
    generation: Arc<Generation>,
    desktop: MacDesktop,
}

impl Managed {
    fn while_active<T>(
        &self,
        read: impl FnOnce() -> Result<T, Unavailable>,
    ) -> Result<T, Unavailable> {
        if self.generation.retired() {
            return Err(Unavailable::Closed);
        }
        let value = read()?;
        if self.generation.retired() {
            return Err(Unavailable::Closed);
        }
        Ok(value)
    }
}

impl Source for Managed {
    fn scope(&self) -> Result<Scope, Unavailable> {
        self.while_active(|| self.desktop.scope())
    }

    fn capture(&self, deadline: Instant) -> Result<Capture, Unavailable> {
        self.while_active(|| self.desktop.capture(deadline))
    }
}
