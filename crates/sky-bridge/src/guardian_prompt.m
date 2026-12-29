#import <AppKit/AppKit.h>
#import <LocalAuthentication/LocalAuthentication.h>
#import <LocalAuthenticationEmbeddedUI/LocalAuthenticationEmbeddedUI.h>

// The app requires macOS 14. Plain cargo builds may use an older target, and a
// runtime availability check would need a compiler library Rust does not link.
#pragma clang diagnostic ignored "-Wunguarded-availability-new"

pid_t sky_front_pid(void);

// Approved input goes to the app in front, so the panel must never take focus.
@interface SkyPromptPanel : NSPanel
@end

@implementation SkyPromptPanel
- (BOOL)canBecomeKeyWindow { return NO; }
- (BOOL)canBecomeMainWindow { return NO; }
@end

// The panel is never key, so the first click must reach the button.
@interface SkyDenyButton : NSButton
@end

@implementation SkyDenyButton
- (BOOL)acceptsFirstMouse:(NSEvent *)event { return YES; }
@end

@interface SkyPromptActions : NSObject
@property (nonatomic, copy) void (^finish)(BOOL approved);
@end

@implementation SkyPromptActions
- (void)deny:(id)sender { self.finish(NO); }
@end

static void after(double seconds, dispatch_block_t block) {
    dispatch_after(dispatch_time(DISPATCH_TIME_NOW, (int64_t)(seconds * NSEC_PER_SEC)),
                   dispatch_get_main_queue(), block);
}

// Returns true only for a Touch ID match made while the panel was visible.
// There is no approve button and no password fallback.
bool sky_guardian_prompt(const char *proposal) {
    @autoreleasepool {
        NSString *text = [NSString stringWithUTF8String:proposal];
        pid_t front = sky_front_pid();
        LAContext *context = [LAContext new];
        LAPolicy policy = LAPolicyDeviceOwnerAuthenticationWithBiometrics;
        context.localizedFallbackTitle = @"";
        context.touchIDAuthenticationAllowableReuseDuration = 0;
        if (!text.length || front <= 0 || ![context canEvaluatePolicy:policy error:nil]) return false;

        NSApplication *app = [NSApplication sharedApplication];
        [app setActivationPolicy:NSApplicationActivationPolicyAccessory];

        // The button holds its target weakly.
        __attribute__((objc_precise_lifetime)) SkyPromptActions *actions = [SkyPromptActions new];
        NSTextField *title = [NSTextField labelWithString:@"Guardian needs your decision"];
        title.font = [NSFont boldSystemFontOfSize:15];
        NSTextField *exact = [NSTextField labelWithString:text];
        exact.font = [NSFont monospacedSystemFontOfSize:12 weight:NSFontWeightRegular];
        exact.maximumNumberOfLines = 0;
        exact.lineBreakMode = NSLineBreakByClipping;
        NSTextField *hint = [NSTextField labelWithString:
            @"Use Touch ID to allow exactly these actions once. Without it, they are denied."];
        LAAuthenticationView *touch = [[LAAuthenticationView alloc] initWithContext:context];
        NSButton *deny = [SkyDenyButton buttonWithTitle:@"Deny" target:actions action:@selector(deny:)];

        NSStackView *stack = [NSStackView stackViewWithViews:@[title, exact, hint, touch, deny]];
        stack.orientation = NSUserInterfaceLayoutOrientationVertical;
        stack.alignment = NSLayoutAttributeLeading;
        stack.spacing = 12;
        stack.edgeInsets = NSEdgeInsetsMake(20, 20, 20, 20);

        SkyPromptPanel *panel = [[SkyPromptPanel alloc]
            initWithContentRect:(NSRect){NSZeroPoint, stack.fittingSize}
                      styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskNonactivatingPanel
                        backing:NSBackingStoreBuffered
                          defer:NO];
        panel.title = @"SkyBridge";
        panel.contentView = stack;
        panel.releasedWhenClosed = NO;
        panel.hidesOnDeactivate = NO;
        // Above on-screen annotations, which the model can draw.
        panel.level = NSScreenSaverWindowLevel;
        panel.collectionBehavior = NSWindowCollectionBehaviorCanJoinAllSpaces
            | NSWindowCollectionBehaviorFullScreenAuxiliary;
        // Best effort: some capture tools ignore this.
        panel.sharingType = NSWindowSharingNone;

        NSScreen *screen = NSScreen.mainScreen;
        if (!screen) return false;
        NSRect area = screen.visibleFrame;
        [panel setFrameOrigin:NSMakePoint(NSMidX(area) - NSWidth(panel.frame) / 2,
                                          NSMidY(area) - NSHeight(panel.frame) / 2)];
        [stack layoutSubtreeIfNeeded];
        NSSize needed = exact.intrinsicContentSize;
        // Rounding aside, no part of the proposal may be cut off.
        BOOL (^complete)(void) = ^BOOL {
            return NSContainsRect(area, panel.frame)
                && NSWidth(exact.frame) + 1 >= needed.width
                && NSHeight(exact.frame) + 1 >= needed.height;
        };
        if (!complete()) return false;

        __block BOOL done = NO;
        __block BOOL allowed = NO;
        void (^finish)(BOOL) = ^(BOOL approved) {
            if (done) return;
            done = YES;
            allowed = approved;
            [panel orderOut:nil];
            [context invalidate];
            [app stop:nil];
            // stop: takes effect only after the run loop handles an event.
            [app postEvent:[NSEvent otherEventWithType:NSEventTypeApplicationDefined
                                              location:NSZeroPoint modifierFlags:0 timestamp:0
                                          windowNumber:0 context:nil subtype:0 data1:0 data2:0]
                   atStart:YES];
        };
        actions.finish = finish;
        BOOL (^shown)(void) = ^BOOL {
            return panel.visible && (panel.occlusionState & NSWindowOcclusionStateVisible) != 0
                && complete();
        };

        [panel orderFrontRegardless];
        // A finger already resting on the sensor must not approve an unread proposal.
        after(1, ^{
            if (done) return;
            if (!shown()) {
                finish(NO);
                return;
            }
            [context evaluatePolicy:policy
                    localizedReason:@"allow the actions shown by SkyBridge"
                              reply:^(BOOL matched, NSError *error) {
                dispatch_async(dispatch_get_main_queue(), ^{
                    if (done) return;
                    if (error || !matched || !shown()) {
                        finish(NO);
                        return;
                    }
                    [panel orderOut:nil];
                    // The same app must be in front once the panel is gone.
                    after(0.15, ^{ finish(sky_front_pid() == front); });
                });
            }];
        });
        after(10, ^{ finish(NO); });
        [app run];
        return done && allowed;
    }
}
