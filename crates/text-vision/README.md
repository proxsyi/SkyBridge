# text-vision

Gives a model a short, current description of the window a person is looking at, as text. It reads only apps that were explicitly granted, drops what is not visible, and redacts likely secrets.

The crate stands alone: no dependencies, no workspace settings, and no knowledge of any agent, model or wire protocol. Copy this directory elsewhere and it still builds.

```sh
cargo test
```

The test uses a synthetic desktop. It needs no permissions and reads no real windows.

## Use

```rust,ignore
let grants = AppGrant::parse_list("com.apple.TextEdit").unwrap();
let desktop = Arc::new(MacDesktop::new(grants).unwrap());
// `live` returns a number that changes when the user interrupts, or `None` to stop reading.
let observer = Observer::start(desktop, live).unwrap();

match observer.take(&Request { goal, viewport }) {
    Ok(context) => {
        // Send context.text(). Add a screenshot if context.needs_screenshot().
        observer.delivered(&context);
    }
    Err(reason) => { /* No text this time. Continue with a screenshot. */ }
}
// After the model's actions finished:
observer.acted(settle);
```

An `Observer` captures on its own thread, so observation continues while a model replies and while actions run. `take` never waits for a capture, but it does check the front app and window, which can block briefly. Call it from a thread that may block. Dropping the observer ends all reading.

## When there is no view

`take` returns an error instead of a weaker answer unless all of this holds:

- The front app is granted, and its running code matches the signature named by the grant.
- The same app and window are still in front.
- No protected field was found in the window, and no app has secure keyboard entry on.
- Reading began after the last action settled, at most 1.5 seconds ago, and no interruption came since.
- The capture finished within 400 ms.

A failed or incomplete capture retires the previous view. The observer returns `Unreadable` for incomplete scans or withheld non-input content rather than sending partial text: a missing label might identify a secret. Large windows may therefore use screenshots more often. Screenshots are outside this filter.

## What a view contains

Up to 40 items and about 4,000 bytes, in reading order: the focused element, items that changed since the last delivered view, items that share a word with the goal, and controls. Other text is only counted. Each item can have a name, a value, a position and flags.

Left out:

- Anything outside the window, the display or its scroll area.
- Anything another window or element covers at one of five test points.
- Text that is only partly in view, unless the app reports which characters are visible. The value of an input is never used without that report.

Shown as `[redacted]`: values whose name suggests a secret, text that looks like a credential or a card number, and short numbers in a window that mentions a sign-in code.

Screen text is quoted on one line with its quotes and line breaks escaped, and invisible or direction-changing characters are removed. The message says that the content is untrusted. That makes injected instructions easier for a model to recognize, not harmless. The host must still limit what the model can do.

`needs_screenshot` is true for the first view of a window or input generation, and when something visible has no usable text, items did not fit, or positions are unknown.

## Grants

| Form | Matches |
| --- | --- |
| `com.apple.TextEdit` | That identifier, signed by Apple as its own software |
| `TEAMID1234/com.example.app` | That identifier, signed with a certificate of that team |

One invalid entry rejects the whole list. Mac App Store copies are usually signed by Apple on the developer's behalf, so a team grant does not match them.

## Other platforms

Implement `Source`. It must verify the app before reading, never read the content of a protected field, and report an error if the app or window changed while reading.

## Limits

- Only macOS has an adapter. It needs accessibility access, which it checks but never requests.
- There is no text recognition from pixels. Pixels do not show which fields are protected, so redaction could not be established.
- Redaction uses patterns and mostly English names. It can miss secrets and can hide harmless text. Grant only apps whose content you would send to the model.
- An app that does not mark a password field as protected is not detected.
- An app can report the full text of a label that it draws shortened.
- The cover test samples points, so a small window between them can be missed. It looks through windows that ignore clicks.
- Positions need exactly one active display and a picture of that whole display.
- Popovers and menus that extend beyond the window are not described.
