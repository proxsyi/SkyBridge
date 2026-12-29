use std::fmt;
use std::time::Instant;

/// A rectangle in desktop points, with the origin at the top left of the main display.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rect {
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

impl Rect {
    pub const fn new(x: f64, y: f64, width: f64, height: f64) -> Self {
        Self { x, y, width, height }
    }

    fn usable(self) -> bool {
        [self.x, self.y, self.width, self.height].iter().all(|v| v.is_finite())
            && self.width > 0.0
            && self.height > 0.0
    }

    /// The shared area, or `None` if there is none or either rectangle is not usable.
    pub fn intersect(self, other: Self) -> Option<Self> {
        if !self.usable() || !other.usable() {
            return None;
        }
        let (x, y) = (self.x.max(other.x), self.y.max(other.y));
        let right = (self.x + self.width).min(other.x + other.width);
        let bottom = (self.y + self.height).min(other.y + other.height);
        Some(Self::new(x, y, right - x, bottom - y)).filter(|rect| rect.usable())
    }

    /// Whether `inner` lies inside, allowing one point for rounding.
    pub(crate) fn holds(self, inner: Self) -> bool {
        self.usable()
            && inner.usable()
            && inner.x >= self.x - 1.0
            && inner.y >= self.y - 1.0
            && inner.x + inner.width <= self.x + self.width + 1.0
            && inner.y + inner.height <= self.y + self.height + 1.0
    }

    pub(crate) fn center(self) -> (f64, f64) {
        (self.x + self.width / 2.0, self.y + self.height / 2.0)
    }

    pub(crate) fn area(self) -> f64 {
        self.width * self.height
    }
}

/// One app the user explicitly allows to be read, named by its verified code signature.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AppGrant {
    bundle_id: String,
    team_id: Option<String>,
}

impl AppGrant {
    /// `com.apple.TextEdit` for software signed by Apple itself, `TEAMID/bundle.id` for others.
    pub fn parse(text: &str) -> Option<Self> {
        let (team_id, bundle_id) = match text.split_once('/') {
            Some((team, bundle)) => (Some(team), bundle),
            None => (None, text),
        };
        // Both parts end up in a code requirement, so allow nothing that could extend it.
        let bundle_ok = bundle_id.contains('.')
            && bundle_id.len() <= 200
            && bundle_id
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        let team_ok = team_id.map_or(true, |team| {
            team.len() == 10 && team.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        });
        (bundle_ok && team_ok).then(|| Self {
            bundle_id: bundle_id.to_owned(),
            team_id: team_id.map(str::to_owned),
        })
    }

    /// A comma-separated list. One invalid entry rejects the whole list.
    pub fn parse_list(text: &str) -> Option<Vec<Self>> {
        text.split(',').map(|entry| Self::parse(entry.trim())).collect()
    }

    pub fn bundle_id(&self) -> &str {
        &self.bundle_id
    }

    pub fn team_id(&self) -> Option<&str> {
        self.team_id.as_deref()
    }
}

/// The verified app and the one window that a capture belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub app: AppGrant,
    pub process: i32,
    /// Identifies the window for as long as it is open.
    pub window: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    Button,
    Toggle,
    Tab,
    Link,
    Menu,
    Slider,
    /// Accepts typed text.
    Input,
    Text,
    Image,
    /// A visible area whose content the source cannot describe.
    Opaque,
    /// A password or otherwise protected field. One of these withholds the whole capture.
    Secure,
}

impl Role {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Button => "button",
            Self::Toggle => "toggle",
            Self::Tab => "tab",
            Self::Link => "link",
            Self::Menu => "menu",
            Self::Slider => "slider",
            Self::Input => "input",
            Self::Text => "text",
            Self::Image => "image",
            Self::Opaque => "area",
            Self::Secure => "protected",
        }
    }

    pub(crate) fn interactive(self) -> bool {
        !matches!(self, Self::Text | Self::Image | Self::Opaque | Self::Secure)
    }
}

/// The text inside an element. Its variants say how much is known about visibility.
pub enum Content {
    /// Already limited by the app to the part that is scrolled into view.
    Visible(String),
    /// May reach beyond the visible part. Used only for an element that is fully in view,
    /// and never for an input.
    Whole(String),
    /// There may be text, but its visible part could not be established.
    Withheld,
}

/// One element as reported by a source. It has no `Debug`, so its text cannot be logged by accident.
pub struct Element {
    pub role: Role,
    /// The name of a control. Empty for plain text.
    pub label: String,
    pub content: Option<Content>,
    pub frame: Rect,
    /// The part of the desktop that the enclosing scroll areas leave visible.
    pub clip: Rect,
    /// No other window or element covers it.
    pub exposed: bool,
    pub focused: bool,
    pub enabled: bool,
}

impl Element {
    /// The part of `frame` that can be on screen, before asking whether something covers it.
    pub(crate) fn region(frame: Rect, clip: Rect, window: Rect) -> Option<Rect> {
        frame.intersect(clip)?.intersect(window)
    }
}

/// Everything read from one window at one moment. Text here is not redacted yet.
pub struct Capture {
    pub scope: Scope,
    pub window: Rect,
    /// Bounds of every active display.
    pub displays: Vec<Rect>,
    /// In reading order.
    pub elements: Vec<Element>,
    /// Set false if the walk was truncated or failed. The observer rejects partial captures.
    pub complete: bool,
}

/// Why there is no view. Never contains screen content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unavailable {
    /// The operating system has not given this process accessibility access.
    NotPermitted,
    /// The front app is not one of the granted apps, or its signature did not verify.
    NotAuthorized,
    /// A protected field is on screen, or an app is reading a password.
    SecureInput,
    /// The window or its position could not be established.
    Unreadable,
    TimedOut,
    /// The front app or window changed.
    Changed,
    /// There is no view newer than the last action or physical input.
    Stale,
    /// The session or its permission has ended.
    Closed,
}

impl Unavailable {
    /// A fixed word, safe for logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotPermitted => "not_permitted",
            Self::NotAuthorized => "not_authorized",
            Self::SecureInput => "secure_input",
            Self::Unreadable => "unreadable",
            Self::TimedOut => "timed_out",
            Self::Changed => "changed",
            Self::Stale => "stale",
            Self::Closed => "closed",
        }
    }
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::error::Error for Unavailable {}

/// Reads the desktop. Calls may block, so they never run on an async thread.
///
/// An implementation must check the app before reading any content, must never read the content
/// of a protected field, and must report an error if the scope changed while it was reading.
pub trait Source: Send + Sync {
    /// Identify the current app and window without reading content.
    fn scope(&self) -> Result<Scope, Unavailable>;

    /// Read the current window. The result is discarded if it arrives after `deadline`.
    fn capture(&self, deadline: Instant) -> Result<Capture, Unavailable>;
}
