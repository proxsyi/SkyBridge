#import <AppKit/AppKit.h>
#import <ApplicationServices/ApplicationServices.h>
#import <Security/Security.h>
#include <limits.h>
#include <libproc.h>
#include <arpa/inet.h>
#include <unistd.h>

// The split router uses a port heuristic. For desktop authority, require the
// actual same-user, signed Skydive client and its established lo0 HTTPS flow
// (the client sees 443 before the system route redirects to the split port).
static bool ownsRoute(pid_t pid, uint16_t port, bool ipv6) {
    struct proc_bsdinfo process = {0};
    if (proc_pidinfo(pid, PROC_PIDTBSDINFO, 0, &process, sizeof(process)) != sizeof(process)
        || process.pbi_uid != geteuid()) return false;
    struct proc_fdinfo fds[2048];
    int bytes = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, fds, sizeof(fds));
    if (bytes <= 0 || bytes >= (int)sizeof(fds)) return false;
    for (size_t i = 0; i < (size_t)bytes / sizeof(*fds); ++i) {
        if (fds[i].proc_fdtype != PROX_FDTYPE_SOCKET) continue;
        struct socket_fdinfo fd = {0};
        if (proc_pidfdinfo(pid, fds[i].proc_fd, PROC_PIDFDSOCKETINFO, &fd, sizeof(fd)) != sizeof(fd)
            || fd.psi.soi_kind != SOCKINFO_TCP || fd.psi.soi_protocol != IPPROTO_TCP) continue;
        const struct tcp_sockinfo *tcp = &fd.psi.soi_proto.pri_tcp;
        const struct in_sockinfo *ip = &tcp->tcpsi_ini;
        if (tcp->tcpsi_state != TSI_S_ESTABLISHED || ip->insi_lport != htons(port)
            || ip->insi_fport != htons(443)) continue;
        if (ipv6 && ip->insi_vflag == INI_IPV6 && IN6_IS_ADDR_LOOPBACK(&ip->insi_laddr.ina_6)
            && IN6_IS_ADDR_LOOPBACK(&ip->insi_faddr.ina_6)) return true;
        if (!ipv6 && ip->insi_vflag == INI_IPV4
            && ip->insi_laddr.ina_46.i46a_addr4.s_addr == htonl(INADDR_LOOPBACK)
            && ip->insi_faddr.ina_46.i46a_addr4.s_addr == htonl(INADDR_LOOPBACK)) return true;
    }
    return false;
}

bool sky_local_client(uint32_t pid, uint16_t port, bool ipv6) {
    @autoreleasepool {
        if (!pid || pid > INT_MAX) return false;
        NSDictionary *guest = @{(__bridge NSString *)kSecGuestAttributePid: @(pid)};
        SecCodeRef code = NULL;
        SecRequirementRef requirement = NULL;
        CFStringRef policy = CFSTR("anchor apple generic and identifier \"com.openai.sky.dive\" and certificate leaf[subject.OU] = \"2DC432GLL2\"");
        bool valid = SecCodeCopyGuestWithAttributes(NULL, (__bridge CFDictionaryRef)guest,
                                                    kSecCSDefaultFlags, &code) == errSecSuccess
            && SecRequirementCreateWithString(policy, kSecCSDefaultFlags, &requirement) == errSecSuccess
            && ownsRoute((pid_t)pid, port, ipv6)
            && SecCodeCheckValidity(code, kSecCSDefaultFlags, requirement) == errSecSuccess;
        if (requirement) CFRelease(requirement);
        if (code) CFRelease(code);
        return valid;
    }
}

// The daemon has no AppKit main run loop. Resolve the current PID synchronously
// and check it again after reading identity instead of polling cached isActive.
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

pid_t sky_front_pid(void) { return frontPID(); }

bool sky_frontmost(char *name, char *bundle, size_t capacity) {
    @autoreleasepool {
        pid_t pid = frontPID();
        if (pid <= 0) return false;
        NSRunningApplication *app = [NSRunningApplication runningApplicationWithProcessIdentifier:pid];
        return app.processIdentifier == pid && app.localizedName.length && app.bundleIdentifier.length &&
            [app.localizedName getCString:name maxLength:capacity encoding:NSUTF8StringEncoding] &&
            [app.bundleIdentifier getCString:bundle maxLength:capacity encoding:NSUTF8StringEncoding] &&
            pid == frontPID();
    }
}
