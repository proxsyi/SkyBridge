//! Reads the front window of a granted app through the macOS accessibility API.
//!
//! It only reads: it never asks for a permission, changes an element, performs an action or
//! captures pixels. Apart from geometry and names, nothing is read from an element until its
//! app is verified and a hit test shows that no other window covers it.

use crate::filter::probe_points;
use crate::model::{AppGrant, Capture, Content, Element, Rect, Role, Scope, Source, Unavailable};
use ffi::*;
use std::ptr::null;
use std::time::{Duration, Instant};

const MAX_GRANTS: usize = 16;
const MAX_NODES: usize = 600;
const MAX_ELEMENTS: usize = 150;
const MAX_CHILDREN: isize = 200;
const MAX_DEPTH: usize = 60;
/// Longest text read from one element, in UTF-16 units.
const MAX_TEXT_UNITS: isize = 8_000;
/// How long one call may wait for the other app, in seconds.
const MESSAGE_TIMEOUT: f32 = 0.1;
/// Kept back from the deadline for the final scope check.
const RESERVE: Duration = Duration::from_millis(80);

/// Neither content nor containers of content.
const IGNORED: [&str; 7] = [
    "AXScrollBar",
    "AXSplitter",
    "AXGrowArea",
    "AXRuler",
    "AXRulerMarker",
    "AXValueIndicator",
    "AXMenuBar",
];

/// Fetched together, in this order. The value is left out so that it is never read from a
/// field that turns out to be protected.
const ATTRIBUTES: [&str; 9] = [
    "AXRole",
    "AXSubrole",
    "AXPosition",
    "AXSize",
    "AXTitle",
    "AXDescription",
    "AXEnabled",
    "AXFocused",
    "AXContainsProtectedContent",
];

/// The desktop of this Mac, limited to the granted apps.
///
/// The process needs accessibility access, which this type checks but never requests. It sets
/// a short accessibility timeout that applies to the whole process.
pub struct MacDesktop {
    grants: Vec<AppGrant>,
}

impl MacDesktop {
    /// `None` without any grants, or with more than a deliberate choice would contain.
    pub fn new(grants: Vec<AppGrant>) -> Option<Self> {
        (1..=MAX_GRANTS)
            .contains(&grants.len())
            .then_some(Self { grants })
    }

    fn front(&self) -> Result<Front, Unavailable> {
        // SAFETY: neither call takes arguments.
        let (trusted, secure) = unsafe { (AXIsProcessTrusted(), IsSecureEventInputEnabled()) };
        if trusted == 0 {
            return Err(Unavailable::NotPermitted);
        }
        if secure != 0 {
            return Err(Unavailable::SecureInput);
        }
        // SAFETY: the call returns a new reference or null.
        let system =
            unsafe { Cf::owned(AXUIElementCreateSystemWide()) }.ok_or(Unavailable::Unreadable)?;
        // SAFETY: `system` is a live accessibility element.
        unsafe { AXUIElementSetMessagingTimeout(system.0, MESSAGE_TIMEOUT) };
        let app = copy(&system, "AXFocusedApplication").ok_or(Unavailable::Unreadable)?;
        let process = process_of(&app).ok_or(Unavailable::Unreadable)?;
        let grant = self.verified(process).ok_or(Unavailable::NotAuthorized)?;
        let window = copy(&app, "AXFocusedWindow")
            .filter(|window| process_of(window) == Some(process))
            .ok_or(Unavailable::Unreadable)?;
        let position = copy(&window, "AXPosition").and_then(|v| pair(&v, AX_POINT));
        let size = copy(&window, "AXSize").and_then(|v| pair(&v, AX_SIZE));
        let (Some([x, y]), Some([width, height])) = (position, size) else {
            return Err(Unavailable::Unreadable);
        };
        Ok(Front {
            scope: Scope {
                app: grant.clone(),
                process,
                // SAFETY: `window` is a live reference.
                window: unsafe { CFHash(window.0) } as u64,
            },
            frame: Rect::new(x, y, width, height),
            system,
            window,
        })
    }

    /// Matches the code signature of the running process, not the name it gives itself.
    fn verified(&self, process: i32) -> Option<&AppGrant> {
        // SAFETY: every pointer is either null where the API allows it or a live reference held
        // by a `Cf`, and the arrays outlive the call that copies them.
        unsafe {
            let number = Cf::owned(CFNumberCreate(
                null(),
                CF_NUMBER_SINT32,
                (&process as *const i32).cast(),
            ))?;
            let (keys, values) = ([kSecGuestAttributePid], [number.0]);
            let attributes = Cf::owned(CFDictionaryCreate(
                null(),
                keys.as_ptr(),
                values.as_ptr(),
                1,
                &raw const kCFTypeDictionaryKeyCallBacks,
                &raw const kCFTypeDictionaryValueCallBacks,
            ))?;
            let mut code = null();
            if SecCodeCopyGuestWithAttributes(null(), attributes.0, 0, &mut code) != 0 {
                return None;
            }
            let code = Cf::owned(code)?;
            self.grants.iter().find(|grant| {
                let mut requirement = null();
                let Some(text) = string(&requirement_text(grant)) else {
                    return false;
                };
                if SecRequirementCreateWithString(text.0, 0, &mut requirement) != 0 {
                    return false;
                }
                Cf::owned(requirement)
                    .is_some_and(|requirement| SecCodeCheckValidity(code.0, 0, requirement.0) == 0)
            })
        }
    }
}

/// `AppGrant` allows only letters, digits, dots and hyphens, so neither part can add a clause.
fn requirement_text(grant: &AppGrant) -> String {
    match grant.team_id() {
        None => format!("anchor apple and identifier \"{}\"", grant.bundle_id()),
        Some(team) => format!(
            "anchor apple generic and identifier \"{}\" and certificate leaf[subject.OU] = \"{team}\"",
            grant.bundle_id()
        ),
    }
}

impl Source for MacDesktop {
    fn scope(&self) -> Result<Scope, Unavailable> {
        let _pool = Pool::new();
        Ok(self.front()?.scope)
    }

    fn capture(&self, deadline: Instant) -> Result<Capture, Unavailable> {
        let _pool = Pool::new();
        let front = self.front()?;
        let displays = displays().ok_or(Unavailable::Unreadable)?;
        let mut walk = Walk {
            front: &front,
            displays: &displays,
            batch: strings(&ATTRIBUTES).ok_or(Unavailable::Unreadable)?,
            stop: deadline.checked_sub(RESERVE).unwrap_or(deadline),
            elements: Vec::new(),
            complete: true,
        };
        walk.run()?;
        let (elements, complete) = (walk.elements, walk.complete);
        let after = self.front()?;
        if after.scope != front.scope || after.frame != front.frame {
            return Err(Unavailable::Changed);
        }
        Ok(Capture {
            window: front.frame,
            scope: front.scope,
            displays,
            elements,
            complete,
        })
    }
}

struct Front {
    scope: Scope,
    frame: Rect,
    system: Cf,
    window: Cf,
}

struct Facts {
    role: String,
    subrole: String,
    frame: Option<Rect>,
    label: String,
    enabled: bool,
    focused: bool,
    protected: bool,
}

struct Walk<'a> {
    front: &'a Front,
    displays: &'a [Rect],
    batch: Cf,
    stop: Instant,
    elements: Vec<Element>,
    complete: bool,
}

impl Walk<'_> {
    fn run(&mut self) -> Result<(), Unavailable> {
        let mut visited = 0;
        let mut stack = vec![(self.front.window.clone(), self.front.frame, 0)];
        while let Some((node, clip, depth)) = stack.pop() {
            if visited == MAX_NODES || self.elements.len() >= MAX_ELEMENTS || self.out_of_time() {
                self.complete = false;
                break;
            }
            visited += 1;
            let Some(facts) = self.facts(&node) else {
                self.complete = false;
                continue;
            };
            let role = role_of(&facts.role, &facts.subrole);
            if role == Some(Role::Input) {
                // Recheck protection immediately before reading editable values.
                match optional_attribute(&node, "AXContainsProtectedContent") {
                    Some(None) => {}
                    Some(Some(value)) if flag(&value) == Some(false) => {}
                    _ => return Err(Unavailable::SecureInput),
                }
                if facts.subrole.is_empty() {
                    match optional_attribute(&node, "AXSubrole") {
                        Some(None) => {}
                        Some(Some(value))
                            if text_of(&value).is_some_and(|v| v != "AXSecureTextField") => {}
                        _ => return Err(Unavailable::SecureInput),
                    }
                }
            }
            if facts.protected || role == Some(Role::Secure) {
                return Err(Unavailable::SecureInput);
            }
            if IGNORED.contains(&facts.role.as_str()) {
                continue;
            }
            if let Some(role) = role {
                self.emit(&node, role, facts, clip);
                continue;
            }

            let scrolls = matches!(
                facts.role.as_str(),
                "AXScrollArea" | "AXWebArea" | "AXTable" | "AXOutline" | "AXList" | "AXBrowser"
            );
            let clip = match facts.frame {
                Some(frame) if scrolls => match frame.intersect(clip) {
                    Some(clip) => clip,
                    None => continue, // the whole area is out of view
                },
                None if scrolls => {
                    // Its content cannot be told apart from what is scrolled away.
                    self.complete = false;
                    continue;
                }
                _ => clip,
            };
            let children = self.children(&node, &facts.role);
            if children.is_empty() {
                self.emit(&node, Role::Opaque, facts, clip);
            } else if depth == MAX_DEPTH {
                self.complete = false;
            } else {
                // Reversed, because the last one pushed is visited first.
                stack.extend(
                    children
                        .into_iter()
                        .rev()
                        .map(|child| (child, clip, depth + 1)),
                );
            }
        }
        Ok(())
    }

    fn out_of_time(&self) -> bool {
        Instant::now() >= self.stop
    }

    fn facts(&self, node: &Cf) -> Option<Facts> {
        let mut out = null();
        // SAFETY: `node` and `batch` are live, and `out` receives a new reference on success.
        let values = unsafe {
            if AXUIElementCopyMultipleAttributeValues(node.0, self.batch.0, 0, &mut out) != 0 {
                return None;
            }
            Cf::owned(out)?
        };
        let values = items(&values)?;
        // A missing attribute holds an error marker, which every reader below rejects by type.
        let [role, subrole, position, size, title, description, enabled, focused, protected] =
            values.as_slice()
        else {
            return None;
        };
        let frame = match (pair(position, AX_POINT), pair(size, AX_SIZE)) {
            (Some([x, y]), Some([width, height])) => Some(Rect::new(x, y, width, height)),
            _ => None,
        };
        let title = batch_optional(node, "AXTitle", title, text_of)?;
        let description = batch_optional(node, "AXDescription", description, text_of)?;
        let label = title
            .filter(|s| !s.trim().is_empty())
            .or(description)
            .unwrap_or_default();
        Some(Facts {
            role: text_of(role)?,
            subrole: batch_optional(node, "AXSubrole", subrole, text_of)?.unwrap_or_default(),
            frame,
            label,
            enabled: flag(enabled).unwrap_or(true),
            focused: flag(focused).unwrap_or(false),
            protected: batch_optional(node, "AXContainsProtectedContent", protected, flag)?
                .unwrap_or(false),
        })
    }

    fn emit(&mut self, node: &Cf, role: Role, facts: Facts, clip: Rect) {
        let Some(frame) = facts.frame else {
            self.complete = false;
            return;
        };
        let on_screen = Element::region(frame, clip, self.front.frame)
            .filter(|region| self.displays.iter().any(|d| d.intersect(*region).is_some()));
        let Some(region) = on_screen else {
            return;
        };
        let exposed = match role {
            Role::Opaque => true,
            _ => match self.exposed(node, region) {
                Some(visible) => visible,
                None => {
                    self.complete = false;
                    return;
                }
            },
        };
        let mut label = facts.label;
        let mut content = None;
        if exposed {
            if label.trim().is_empty() {
                label = match facts.subrole.as_str() {
                    "AXCloseButton" => "Close window".to_owned(),
                    "AXMinimizeButton" => "Minimize window".to_owned(),
                    "AXZoomButton" | "AXFullScreenButton" => "Zoom window".to_owned(),
                    _ => String::new(),
                };
            }
            content = self.content(node, role, &mut label);
        }
        self.elements.push(Element {
            role,
            label,
            content,
            frame,
            clip,
            exposed,
            focused: facts.focused,
            enabled: facts.enabled,
        });
    }

    fn content(&self, node: &Cf, role: Role, label: &mut String) -> Option<Content> {
        let value = || copy(node, "AXValue");
        match role {
            Role::Input => Some(visible_text(node).map_or(Content::Withheld, Content::Visible)),
            Role::Text => {
                label.clear();
                // Never substitute a full value for a failed or empty visible range.
                let text = match optional_attribute(node, "AXVisibleCharacterRange") {
                    Some(Some(range)) => text_in_range(node, &range).map(Content::Visible),
                    Some(None) => value().as_ref().and_then(text_of).map(Content::Whole),
                    None => None,
                };
                Some(text.unwrap_or(Content::Withheld))
            }
            Role::Toggle | Role::Tab => {
                let Some(number) = value().as_ref().and_then(number) else {
                    return Some(Content::Withheld);
                };
                let state = match number {
                    0.0 => "off",
                    1.0 => "on",
                    _ => "mixed",
                };
                Some(Content::Whole(state.to_owned()))
            }
            Role::Menu | Role::Slider => {
                let state =
                    value().and_then(|v| text_of(&v).or_else(|| number(&v).map(|n| n.to_string())));
                Some(state.map_or(Content::Withheld, Content::Whole))
            }
            _ => None,
        }
    }

    fn children(&mut self, node: &Cf, role: &str) -> Vec<Cf> {
        let children = match role {
            // All rows of a long table would be slow, and most are scrolled away.
            "AXTable" | "AXOutline" => list(node, "AXVisibleRows", MAX_CHILDREN),
            "AXList" => list(node, "AXVisibleChildren", MAX_CHILDREN),
            _ => list(node, "AXChildren", MAX_CHILDREN),
        };
        let children = children.unwrap_or_else(|| {
            self.complete = false;
            Vec::new()
        });
        self.complete &= (children.len() as isize) < MAX_CHILDREN;
        children
    }

    /// Ask the system what is on top at several points. This sees every window that takes
    /// clicks, whoever owns it, and looks through transparent click-through overlays.
    fn exposed(&self, node: &Cf, region: Rect) -> Option<bool> {
        for (x, y) in probe_points(region) {
            if self.out_of_time() {
                return None;
            }
            let mut out = null();
            // SAFETY: `system` is live, and `out` receives a new reference on success.
            let hit = unsafe {
                if AXUIElementCopyElementAtPosition(
                    self.front.system.0,
                    x as f32,
                    y as f32,
                    &mut out,
                ) != 0
                {
                    return None;
                }
                Cf::owned(out)
            };
            let hit = hit?;
            // A popover can share both process and window with the covered node.
            if !hit.same_as(node)
                || process_of(&hit)? != self.front.scope.process
                || !copy(&hit, "AXWindow")?.same_as(&self.front.window)
            {
                return Some(false);
            }
        }
        Some(true)
    }
}

fn role_of(role: &str, subrole: &str) -> Option<Role> {
    Some(match (role, subrole) {
        ("AXSecureTextField", _) | (_, "AXSecureTextField") => Role::Secure,
        (_, "AXTabButton") => Role::Tab,
        (_, "AXSwitch" | "AXToggle") | ("AXCheckBox" | "AXRadioButton", _) => Role::Toggle,
        ("AXButton" | "AXMenuButton" | "AXMenuItem" | "AXDisclosureTriangle", _) => Role::Button,
        ("AXPopUpButton", _) => Role::Menu,
        ("AXTextField" | "AXTextArea" | "AXComboBox", _) => Role::Input,
        ("AXSlider" | "AXIncrementor", _) => Role::Slider,
        ("AXLink", _) => Role::Link,
        ("AXStaticText", _) => Role::Text,
        ("AXImage", _) => Role::Image,
        _ => return None,
    })
}

/// Only the characters scrolled into view. `None` if the app does not report which ones are.
fn visible_text(node: &Cf) -> Option<String> {
    let range = copy(node, "AXVisibleCharacterRange")?;
    text_in_range(node, &range)
}

fn text_in_range(node: &Cf, range: &Cf) -> Option<String> {
    let length = range_length(range)?;
    if length == 0 {
        return Some(String::new());
    }
    if !(1..=MAX_TEXT_UNITS).contains(&length) {
        return None;
    }
    let name = string("AXStringForRange")?;
    let mut out = null();
    // SAFETY: all three arguments are live, and `out` receives a new reference on success.
    let text = unsafe {
        if AXUIElementCopyParameterizedAttributeValue(node.0, name.0, range.0, &mut out) != 0 {
            return None;
        }
        Cf::owned(out)?
    };
    text_of(&text)
}

fn displays() -> Option<Vec<Rect>> {
    let mut ids = [0_u32; 16];
    let mut count = 0_u32;
    // SAFETY: `ids` has room for the number of entries passed.
    if unsafe { CGGetActiveDisplayList(ids.len() as u32, ids.as_mut_ptr(), &mut count) } != 0 {
        return None;
    }
    let rects = ids.iter().take(count as usize).map(|id| {
        // SAFETY: takes and returns plain values.
        let bounds = unsafe { CGDisplayBounds(*id) };
        Rect::new(bounds.x, bounds.y, bounds.width, bounds.height)
    });
    Some(rects.collect())
}

fn copy(element: &Cf, attribute: &str) -> Option<Cf> {
    optional_attribute(element, attribute).flatten()
}

// Outer None is a read failure, not permission to substitute a broader value.
fn optional_attribute(element: &Cf, attribute: &str) -> Option<Option<Cf>> {
    let name = string(attribute)?;
    let mut out = null();
    // SAFETY: both arguments are live, and `out` receives a new reference on success.
    unsafe {
        match AXUIElementCopyAttributeValue(element.0, name.0, &mut out) {
            0 => Cf::owned(out).map(Some),
            AX_ATTRIBUTE_UNSUPPORTED | AX_NO_VALUE => Some(None),
            _ => None,
        }
    }
}

/// At most `limit` elements. An attribute without a value is an empty list, but any other
/// failure is `None`.
fn list(element: &Cf, attribute: &str, limit: isize) -> Option<Vec<Cf>> {
    let name = string(attribute)?;
    let mut out = null();
    // SAFETY: both arguments are live, and `out` receives a new reference on success.
    let values = unsafe {
        match AXUIElementCopyAttributeValues(element.0, name.0, 0, limit, &mut out) {
            0 => Cf::owned(out)?,
            AX_NO_VALUE => return Some(Vec::new()),
            // Some apps reject index zero of an empty list instead of returning no value.
            AX_ILLEGAL_ARGUMENT => {
                let mut count = -1;
                return (AXUIElementGetAttributeValueCount(element.0, name.0, &mut count) == 0
                    && count == 0)
                    .then(Vec::new);
            }
            AX_ATTRIBUTE_UNSUPPORTED if attribute == "AXVisibleChildren" => {
                return list(element, "AXChildren", limit);
            }
            // Leaf elements do not have this attribute at all.
            AX_ATTRIBUTE_UNSUPPORTED if attribute == "AXChildren" => return Some(Vec::new()),
            _ => return None,
        }
    };
    let children = items(&values)?;
    // SAFETY: each retained item is a live CF object. Reject non-elements before AX calls.
    children
        .iter()
        .all(|child| unsafe { CFGetTypeID(child.0) == AXUIElementGetTypeID() })
        .then_some(children)
}

fn process_of(element: &Cf) -> Option<i32> {
    let mut process = 0;
    // SAFETY: the type is checked before the element is used as one.
    let read = unsafe {
        CFGetTypeID(element.0) == AXUIElementGetTypeID()
            && AXUIElementGetPid(element.0, &mut process) == 0
    };
    (read && process > 0).then_some(process)
}

/// An owned Core Foundation reference.
struct Cf(Ref);

impl Cf {
    /// SAFETY: `reference` is null or a reference the caller owns and gives up.
    unsafe fn owned(reference: Ref) -> Option<Self> {
        (!reference.is_null()).then_some(Self(reference))
    }

    fn same_as(&self, other: &Self) -> bool {
        // SAFETY: both references are live.
        unsafe { CFEqual(self.0, other.0) != 0 }
    }
}

impl Clone for Cf {
    fn clone(&self) -> Self {
        // SAFETY: the reference is live, and the new one is released by its own drop.
        Self(unsafe { CFRetain(self.0) })
    }
}

impl Drop for Cf {
    fn drop(&mut self) {
        // SAFETY: this value owns exactly one reference.
        unsafe { CFRelease(self.0) }
    }
}

/// Frees temporary objects that the system frameworks create on this thread.
struct Pool(*mut std::ffi::c_void);

impl Pool {
    fn new() -> Self {
        // SAFETY: popped on the same thread by drop, after everything created later.
        Self(unsafe { objc_autoreleasePoolPush() })
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // SAFETY: the pool pushed in `new`.
        unsafe { objc_autoreleasePoolPop(self.0) }
    }
}

fn string(text: &str) -> Option<Cf> {
    // SAFETY: the bytes are valid UTF-8 and are copied during the call.
    unsafe {
        Cf::owned(CFStringCreateWithBytes(
            null(),
            text.as_ptr(),
            text.len() as isize,
            CF_STRING_UTF8,
            0,
        ))
    }
}

fn strings(texts: &[&str]) -> Option<Cf> {
    let owned: Vec<Cf> = texts
        .iter()
        .map(|text| string(text))
        .collect::<Option<_>>()?;
    let raw: Vec<Ref> = owned.iter().map(|text| text.0).collect();
    // SAFETY: the array copies the pointers and retains every string.
    unsafe {
        Cf::owned(CFArrayCreate(
            null(),
            raw.as_ptr(),
            raw.len() as isize,
            &raw const kCFTypeArrayCallBacks,
        ))
    }
}

/// The entries of an array, or none if it is something else.
fn items(array: &Cf) -> Option<Vec<Cf>> {
    // SAFETY: the type is checked first, indexes stay in range, and every entry is retained
    // before the array can go away.
    unsafe {
        if CFGetTypeID(array.0) != CFArrayGetTypeID() {
            return None;
        }
        (0..CFArrayGetCount(array.0))
            .map(|index| {
                let item = CFArrayGetValueAtIndex(array.0, index);
                (!item.is_null()).then(|| Cf(CFRetain(item)))
            })
            .collect()
    }
}

fn text_of(value: &Cf) -> Option<String> {
    // SAFETY: the type is checked first, and the buffer has the capacity that is passed.
    unsafe {
        if CFGetTypeID(value.0) != CFStringGetTypeID()
            || CFStringGetLength(value.0) > MAX_TEXT_UNITS
        {
            return None;
        }
        // Three bytes hold any UTF-16 unit, plus one for the terminator.
        let mut buffer = vec![0_u8; CFStringGetLength(value.0) as usize * 3 + 1];
        let capacity = buffer.len() as isize;
        if CFStringGetCString(
            value.0,
            buffer.as_mut_ptr().cast(),
            capacity,
            CF_STRING_UTF8,
        ) == 0
        {
            return None;
        }
        buffer.truncate(buffer.iter().position(|byte| *byte == 0)?);
        String::from_utf8(buffer).ok()
    }
}

fn number(value: &Cf) -> Option<f64> {
    if let Some(flag) = flag(value) {
        return Some(f64::from(u8::from(flag)));
    }
    let mut number = 0.0_f64;
    // SAFETY: the type is checked first, and the output matches the requested number type.
    let read = unsafe {
        CFGetTypeID(value.0) == CFNumberGetTypeID()
            && CFNumberGetValue(value.0, CF_NUMBER_FLOAT64, (&mut number as *mut f64).cast()) != 0
    };
    read.then_some(number)
}

// A missing optional attribute is harmless. A timeout or malformed value can hide
// a sensitivity cue. Only retry an ambiguous null placeholder, not a failed read.
fn batch_optional<T>(
    node: &Cf,
    name: &str,
    value: &Cf,
    decode: fn(&Cf) -> Option<T>,
) -> Option<Option<T>> {
    if let Some(decoded) = decode(value) {
        return Some(Some(decoded));
    }
    let mut error = 0_i32;
    // SAFETY: check the CF and AX types before reading the signed 32-bit AXError.
    unsafe {
        let kind = CFGetTypeID(value.0);
        if kind == CFNullGetTypeID() {
            return match optional_attribute(node, name)? {
                Some(single) => decode(&single).map(Some),
                None => Some(None),
            };
        }
        if kind == AXValueGetTypeID()
            && AXValueGetType(value.0) == AX_ERROR
            && AXValueGetValue(value.0, AX_ERROR, (&mut error as *mut i32).cast()) != 0
            && matches!(error, AX_ATTRIBUTE_UNSUPPORTED | AX_NO_VALUE)
        {
            return Some(None);
        }
    }
    None
}

fn flag(value: &Cf) -> Option<bool> {
    // SAFETY: the type is checked first.
    unsafe {
        (CFGetTypeID(value.0) == CFBooleanGetTypeID()).then(|| CFBooleanGetValue(value.0) != 0)
    }
}

/// A point or a size, which are both two `f64` values.
fn pair(value: &Cf, kind: u32) -> Option<[f64; 2]> {
    debug_assert!(matches!(kind, AX_POINT | AX_SIZE));
    let mut out = [0.0_f64; 2];
    // SAFETY: the type and kind are checked first, and `out` has the layout of that kind.
    let read = unsafe {
        CFGetTypeID(value.0) == AXValueGetTypeID()
            && AXValueGetType(value.0) == kind
            && AXValueGetValue(value.0, kind, out.as_mut_ptr().cast()) != 0
    };
    read.then_some(out)
}

fn range_length(value: &Cf) -> Option<isize> {
    let mut out = [0_isize; 2];
    // SAFETY: the type and kind are checked first, and a range is a location and a length.
    let read = unsafe {
        CFGetTypeID(value.0) == AXValueGetTypeID()
            && AXValueGetType(value.0) == AX_RANGE
            && AXValueGetValue(value.0, AX_RANGE, out.as_mut_ptr().cast()) != 0
    };
    read.then_some(out[1])
}

#[allow(non_upper_case_globals, non_snake_case)]
mod ffi {
    use std::ffi::{c_char, c_void};

    pub type Ref = *const c_void;

    #[repr(C)]
    pub struct CGRect {
        pub x: f64,
        pub y: f64,
        pub width: f64,
        pub height: f64,
    }

    pub const AX_POINT: u32 = 1;
    pub const AX_SIZE: u32 = 2;
    pub const AX_RANGE: u32 = 4;
    pub const AX_ERROR: u32 = 5;
    pub const AX_ILLEGAL_ARGUMENT: i32 = -25201;
    pub const AX_ATTRIBUTE_UNSUPPORTED: i32 = -25205;
    pub const AX_NO_VALUE: i32 = -25212;
    pub const CF_NUMBER_SINT32: isize = 3;
    pub const CF_NUMBER_FLOAT64: isize = 6;
    pub const CF_STRING_UTF8: u32 = 0x0800_0100;

    #[link(name = "ApplicationServices", kind = "framework")]
    unsafe extern "C" {
        pub fn AXIsProcessTrusted() -> u8;
        pub fn AXUIElementCreateSystemWide() -> Ref;
        pub fn AXUIElementGetTypeID() -> usize;
        pub fn AXUIElementGetPid(element: Ref, process: *mut i32) -> i32;
        pub fn AXUIElementSetMessagingTimeout(element: Ref, seconds: f32) -> i32;
        pub fn AXUIElementCopyAttributeValue(element: Ref, name: Ref, value: *mut Ref) -> i32;
        pub fn AXUIElementGetAttributeValueCount(element: Ref, name: Ref, count: *mut isize)
            -> i32;
        pub fn AXUIElementCopyAttributeValues(
            element: Ref,
            name: Ref,
            index: isize,
            limit: isize,
            values: *mut Ref,
        ) -> i32;
        pub fn AXUIElementCopyMultipleAttributeValues(
            element: Ref,
            names: Ref,
            options: u32,
            values: *mut Ref,
        ) -> i32;
        pub fn AXUIElementCopyParameterizedAttributeValue(
            element: Ref,
            name: Ref,
            parameter: Ref,
            value: *mut Ref,
        ) -> i32;
        pub fn AXUIElementCopyElementAtPosition(element: Ref, x: f32, y: f32, hit: *mut Ref)
            -> i32;
        pub fn AXValueGetTypeID() -> usize;
        pub fn AXValueGetType(value: Ref) -> u32;
        pub fn AXValueGetValue(value: Ref, kind: u32, out: *mut c_void) -> u8;
    }

    #[link(name = "Carbon", kind = "framework")]
    unsafe extern "C" {
        pub fn IsSecureEventInputEnabled() -> u8;
    }

    #[link(name = "CoreGraphics", kind = "framework")]
    unsafe extern "C" {
        pub fn CGGetActiveDisplayList(limit: u32, ids: *mut u32, count: *mut u32) -> i32;
        pub fn CGDisplayBounds(id: u32) -> CGRect;
    }

    #[link(name = "Security", kind = "framework")]
    unsafe extern "C" {
        pub static kSecGuestAttributePid: Ref;
        pub fn SecCodeCopyGuestWithAttributes(
            host: Ref,
            attributes: Ref,
            flags: u32,
            guest: *mut Ref,
        ) -> i32;
        pub fn SecRequirementCreateWithString(text: Ref, flags: u32, out: *mut Ref) -> i32;
        pub fn SecCodeCheckValidity(code: Ref, flags: u32, requirement: Ref) -> i32;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        pub static kCFTypeArrayCallBacks: c_void;
        pub static kCFTypeDictionaryKeyCallBacks: c_void;
        pub static kCFTypeDictionaryValueCallBacks: c_void;
        pub fn CFRetain(value: Ref) -> Ref;
        pub fn CFRelease(value: Ref);
        pub fn CFEqual(a: Ref, b: Ref) -> u8;
        pub fn CFHash(value: Ref) -> usize;
        pub fn CFNullGetTypeID() -> usize;
        pub fn CFGetTypeID(value: Ref) -> usize;
        pub fn CFArrayGetTypeID() -> usize;
        pub fn CFArrayGetCount(array: Ref) -> isize;
        pub fn CFArrayGetValueAtIndex(array: Ref, index: isize) -> Ref;
        pub fn CFArrayCreate(
            allocator: Ref,
            values: *const Ref,
            count: isize,
            callbacks: *const c_void,
        ) -> Ref;
        pub fn CFDictionaryCreate(
            allocator: Ref,
            keys: *const Ref,
            values: *const Ref,
            count: isize,
            key_callbacks: *const c_void,
            value_callbacks: *const c_void,
        ) -> Ref;
        pub fn CFBooleanGetTypeID() -> usize;
        pub fn CFBooleanGetValue(value: Ref) -> u8;
        pub fn CFNumberGetTypeID() -> usize;
        pub fn CFNumberCreate(allocator: Ref, kind: isize, value: *const c_void) -> Ref;
        pub fn CFNumberGetValue(number: Ref, kind: isize, out: *mut c_void) -> u8;
        pub fn CFStringGetTypeID() -> usize;
        pub fn CFStringGetLength(string: Ref) -> isize;
        pub fn CFStringGetCString(
            string: Ref,
            buffer: *mut c_char,
            capacity: isize,
            encoding: u32,
        ) -> u8;
        pub fn CFStringCreateWithBytes(
            allocator: Ref,
            bytes: *const u8,
            length: isize,
            encoding: u32,
            external: u8,
        ) -> Ref;
    }

    #[link(name = "objc", kind = "dylib")]
    unsafe extern "C" {
        pub fn objc_autoreleasePoolPush() -> *mut c_void;
        pub fn objc_autoreleasePoolPop(pool: *mut c_void);
    }
}
