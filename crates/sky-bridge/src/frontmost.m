#import <AppKit/AppKit.h>
#import <ApplicationServices/ApplicationServices.h>

// The daemon has no AppKit main run loop. Cross-check the workspace snapshot
// against a synchronous Process Manager lookup rather than polling isActive.
static pid_t frontPID(void) {
    ProcessSerialNumber process;
    pid_t pid = 0;
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
    if (GetFrontProcess(&process) != noErr || GetProcessPID(&process, &pid) != noErr)
        return 0;
#pragma clang diagnostic pop
    return pid;
}

bool sky_frontmost(char *name, char *bundle, size_t capacity) {
    @autoreleasepool {
        NSRunningApplication *app = NSWorkspace.sharedWorkspace.frontmostApplication;
        pid_t pid = app.processIdentifier;
        return pid > 0 && app.localizedName.length && app.bundleIdentifier.length &&
            [app.localizedName getCString:name maxLength:capacity encoding:NSUTF8StringEncoding] &&
            [app.bundleIdentifier getCString:bundle maxLength:capacity encoding:NSUTF8StringEncoding] &&
            pid == frontPID();
    }
}
