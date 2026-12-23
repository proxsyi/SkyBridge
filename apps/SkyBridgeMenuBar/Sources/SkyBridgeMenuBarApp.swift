import AppKit
import Foundation
import ServiceManagement
import SwiftUI

struct BridgePreset: Codable, Identifiable, Equatable {
    var id: String { url }
    let name: String
    let url: String
    let kind: String?

    /// Short label shown next to the preset's name. Blank for "unknown" so a
    /// preset saved before auto-detection existed doesn't show a false claim.
    var kindLabel: String {
        switch kind {
        case "native": return "Native"
        case "openai-compatible": return "OpenAI-Compatible"
        default: return ""
        }
    }
}

struct BridgeStatusResponse: Codable {
    let ok: Bool
    let mode: String
    let upstream_url: String
    let upstream_scheme: String
    let upstream_healthy: Bool
    let upstream_rtt_ms: Double?
    let upstream_error: String?
    let presets: [BridgePreset]
    let active_vault_profile: String
    let system_route_installed: Bool
    let route_error: String?
    let route_watchdog_ready: Bool?
    let watchdog_update_required: Bool?
    let cert_trusted: Bool?
    let boot_route_daemon_installed: Bool?
    let intercepted_connections: UInt64
    let passthrough_connections: UInt64
    let trace_dir: String
    let trajectory_count: Int?

    var customRouteReady: Bool {
        mode == "custom" && system_route_installed && cert_trusted != false && route_watchdog_ready != false
    }
}

@MainActor
final class BridgeViewModel: ObservableObject {
    @Published var bridgeOnline: Bool = false
    @Published var status: BridgeStatusResponse?
    @Published var urlInput: String = "http://127.0.0.1:8765"
    @Published var presetNameInput: String = ""
    @Published var isSwitching: Bool = false
    @Published var isRunningBootstrap: Bool = false
    @Published var loginItemEnabled: Bool = false
    @Published var bannerMessage: String?

    // First-Run Onboarding state
    private static let onboardingCompletedKey = "SkyBridgeOnboardingCompleted"
    private static let onboardingChatGPTSignedInKey = "SkyBridgeOnboardingChatGPTSignedIn"
    private static let onboardingSkydiveReadyKey = "SkyBridgeOnboardingSkydiveReady"

    @Published var onboardingCompleted: Bool
    @Published var showOnboardingManually: Bool = false
    @Published var chatGPTInstalled: Bool = false
    @Published var skydiveInstalled: Bool = false
    @Published var chatGPTAppPath: String? = nil
    @Published var skydiveAppPath: String? = nil
    @Published var chatGPTSignedInChecked: Bool {
        didSet {
            UserDefaults.standard.set(chatGPTSignedInChecked, forKey: Self.onboardingChatGPTSignedInKey)
        }
    }
    @Published var skydivePermissionsChecked: Bool {
        didSet {
            UserDefaults.standard.set(skydivePermissionsChecked, forKey: Self.onboardingSkydiveReadyKey)
        }
    }

    let trajectoryStore: TrajectoryStore
    let adminBaseURL: String
    let repoRoot: String

    private var timer: Timer?
    private var didSyncInitialURL = false
    private var didAttemptAutoLaunch = false
    private var didReportInitialStatus = false
    private var pendingOnboardingFallback = false
    private let hadStoredOnboardingPreference: Bool
    private var ownedBridgeProcess: Process?
    var onInitialStatusLoaded: ((BridgeStatusResponse) -> Void)?
    var onInitialOnboardingFallback: (() -> Void)?
    var onEnsureControlWindowVisible: (() -> Void)?

    init() {
        ProcessInfo.processInfo.disableAutomaticTermination("SkyBridge Menu Bar Utility")
        let defaults = UserDefaults.standard
        let storedPrefExists = (defaults.object(forKey: Self.onboardingCompletedKey) != nil)
        self.hadStoredOnboardingPreference = storedPrefExists
        self.onboardingCompleted = defaults.bool(forKey: Self.onboardingCompletedKey)
        self.chatGPTSignedInChecked = defaults.bool(forKey: Self.onboardingChatGPTSignedInKey)
        self.skydivePermissionsChecked = defaults.bool(forKey: Self.onboardingSkydiveReadyKey)
        if CommandLine.arguments.contains("--show-onboarding") {
            self.showOnboardingManually = true
        }

        let detectedRepo = ProcessInfo.processInfo.environment["SKY_BRIDGE_REPO_ROOT"]
            ?? Self.detectRepoRoot()
        self.repoRoot = detectedRepo
        self.adminBaseURL = ProcessInfo.processInfo.environment["SKY_BRIDGE_ADMIN_URL"]
            ?? "http://127.0.0.1:8766"

        let initialTracePath = Self.resolveDefaultTracePath(repoRoot: detectedRepo)
        self.trajectoryStore = TrajectoryStore(
            initialTraceRoot: URL(fileURLWithPath: initialTracePath),
            adminBaseURL: self.adminBaseURL
        )
        self.loginItemEnabled = Self.queryLoginItemEnabled()
        refreshInstalledApps()
        startPolling()
    }

    static func detectRepoRoot() -> String {
        let execPath = URL(fileURLWithPath: CommandLine.arguments.first ?? Bundle.main.bundlePath)
            .resolvingSymlinksInPath()
        let fm = FileManager.default
        var candidate = execPath.deletingLastPathComponent()
        for _ in 0..<6 {
            if fm.fileExists(atPath: candidate.appendingPathComponent("scripts/sky_bridge_route.sh").path) {
                return candidate.path
            }
            candidate.deleteLastPathComponent()
        }
        return "\(NSHomeDirectory())/Library/Application Support/SkyBridge"
    }

    static func resolveDefaultTracePath(repoRoot: String) -> String {
        if let env = ProcessInfo.processInfo.environment["SKY_BRIDGE_TRACE_DIR"], !env.isEmpty {
            return env
        }
        let fm = FileManager.default
        let repoTraces = "\(repoRoot)/logs/model_traces"
        if fm.fileExists(atPath: repoTraces) {
            return repoTraces
        }
        let appSupportTraces = "\(NSHomeDirectory())/Library/Application Support/SkyBridge/traces"
        try? fm.createDirectory(atPath: appSupportTraces, withIntermediateDirectories: true)
        return appSupportTraces
    }

    static func queryLoginItemEnabled() -> Bool {
        if #available(macOS 13.0, *) {
            return SMAppService.mainApp.status == .enabled
        }
        return false
    }

    func toggleLoginItem() {
        guard #available(macOS 13.0, *) else { return }
        do {
            if SMAppService.mainApp.status == .enabled {
                try SMAppService.mainApp.unregister()
            } else {
                try SMAppService.mainApp.register()
            }
            loginItemEnabled = (SMAppService.mainApp.status == .enabled)
            bannerMessage = nil
        } catch {
            bannerMessage = L(
                "Failed to update Launch at Login (move SkyBridge.app to /Applications and retry): \(error.localizedDescription)",
                "开机自启设置失败（请将 App 拖入 /Applications 后重试）：\(error.localizedDescription)"
            )
            loginItemEnabled = (SMAppService.mainApp.status == .enabled)
        }
    }

    func resolveBundledBridgeBinary() -> String? {
        let fm = FileManager.default
        var candidates: [String] = []
        let bundleURL = Bundle.main.bundleURL
        candidates.append(bundleURL.appendingPathComponent("Contents/Helpers/sky-bridge").path)
        let execDir = URL(fileURLWithPath: CommandLine.arguments.first ?? Bundle.main.bundlePath)
            .resolvingSymlinksInPath()
            .deletingLastPathComponent()
        candidates.append(execDir.appendingPathComponent("../Helpers/sky-bridge").standardizedFileURL.path)
        candidates.append(execDir.appendingPathComponent("sky-bridge").path)
        candidates.append("\(repoRoot)/target/release/sky-bridge")
        candidates.append("\(repoRoot)/sky-bridge")
        return candidates.first(where: { fm.isExecutableFile(atPath: $0) })
    }

    func resolveRouteScriptPath() -> String? {
        let fm = FileManager.default
        var candidates: [String] = []
        let bundleURL = Bundle.main.bundleURL
        candidates.append(bundleURL.appendingPathComponent("Contents/Resources/sky_bridge_route.sh").path)
        let execDir = URL(fileURLWithPath: CommandLine.arguments.first ?? Bundle.main.bundlePath)
            .resolvingSymlinksInPath()
            .deletingLastPathComponent()
        candidates.append(execDir.appendingPathComponent("../Resources/sky_bridge_route.sh").standardizedFileURL.path)
        candidates.append("\(repoRoot)/scripts/sky_bridge_route.sh")
        return candidates.first(where: { fm.fileExists(atPath: $0) })
    }

    var bridgeLogFilePath: String {
        let dir = "\(NSHomeDirectory())/Library/Logs/SkyBridge"
        try? FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true)
        return "\(dir)/bridge.log"
    }

    func startPolling() {
        Task {
            await refreshStatus()
            if !bridgeOnline && !didAttemptAutoLaunch {
                didAttemptAutoLaunch = true
                let launched = launchLocalBridgeDaemon(silentIfMissing: true)
                if launched {
                    // Wait for the daemon startup window (~2s) before deciding whether to open onboarding,
                    // avoiding a brief window flash for already-authorized upgrading users.
                    for _ in 0..<8 {
                        try? await Task.sleep(nanoseconds: 250_000_000)
                        await refreshStatus()
                        if bridgeOnline { break }
                    }
                }
            }
            if !didReportInitialStatus && shouldDisplayOnboarding {
                if let fallback = onInitialOnboardingFallback {
                    fallback()
                } else {
                    pendingOnboardingFallback = true
                }
            }
        }
        timer = Timer.scheduledTimer(withTimeInterval: 2.0, repeats: true) { [weak self] _ in
            guard let self else { return }
            Task { @MainActor in
                await self.refreshStatus()
                if self.shouldDisplayOnboarding {
                    self.refreshInstalledApps()
                }
            }
        }
    }

    func consumePendingOnboardingFallbackIfNeeded() -> Bool {
        guard pendingOnboardingFallback, !didReportInitialStatus, shouldDisplayOnboarding else {
            return false
        }
        pendingOnboardingFallback = false
        return true
    }

    // MARK: - Onboarding Helpers & State

    var shouldDisplayOnboarding: Bool {
        !onboardingCompleted || showOnboardingManually
    }

    var isLocalCATrusted: Bool {
        bridgeOnline && (status?.cert_trusted == true)
    }

    var isRouteWatchdogReady: Bool {
        guard bridgeOnline, let st = status else { return false }
        let ready = st.route_watchdog_ready ?? st.system_route_installed
        return ready && (st.watchdog_update_required != true)
    }

    var isSystemAuthorizationReady: Bool {
        isLocalCATrusted && isRouteWatchdogReady
    }

    var isStep1Complete: Bool {
        chatGPTSignedInChecked && skydivePermissionsChecked
    }

    var isStep2Complete: Bool {
        isSystemAuthorizationReady
    }

    var canCompleteOnboarding: Bool {
        isStep1Complete && isStep2Complete
    }

    var completedOnboardingStepCount: Int {
        (isStep1Complete ? 1 : 0) + (isStep2Complete ? 1 : 0)
    }

    func refreshInstalledApps() {
        let fm = FileManager.default
        let home = NSHomeDirectory()

        let chatGPTCandidates = [
            "/Applications/ChatGPT.app",
            "\(home)/Applications/ChatGPT.app"
        ]
        var detectedChatGPT = chatGPTCandidates.first(where: { fm.fileExists(atPath: $0) })
        if detectedChatGPT == nil,
           let bundleURL = NSWorkspace.shared.urlForApplication(withBundleIdentifier: "com.openai.chat") {
            detectedChatGPT = bundleURL.path
        }
        chatGPTAppPath = detectedChatGPT
        chatGPTInstalled = (detectedChatGPT != nil)

        let skydiveCandidates = [
            "/Applications/Skydive.app",
            "\(home)/Applications/Skydive.app",
            "\(home)/.codex/skydive/Skydive.app"
        ]
        let detectedSkydive = skydiveCandidates.first(where: { fm.fileExists(atPath: $0) })
        skydiveAppPath = detectedSkydive
        skydiveInstalled = (detectedSkydive != nil)
    }

    func openChatGPTAppOrDownload() {
        refreshInstalledApps()
        if let path = chatGPTAppPath {
            NSWorkspace.shared.open(URL(fileURLWithPath: path))
        } else if let url = URL(string: "https://chatgpt.com/download") {
            NSWorkspace.shared.open(url)
        }
    }

    func openPrivacySecuritySettings() {
        if let url = URL(string: "x-apple.systempreferences:com.apple.preference.security?Privacy") {
            NSWorkspace.shared.open(url)
        }
    }

    func completeOnboarding() {
        onboardingCompleted = true
        showOnboardingManually = false
        UserDefaults.standard.set(true, forKey: Self.onboardingCompletedKey)
    }

    func reopenOnboarding() {
        refreshInstalledApps()
        showOnboardingManually = true
        onEnsureControlWindowVisible?()
    }

    func dismissManualOnboarding() {
        if onboardingCompleted {
            showOnboardingManually = false
        }
    }

    func resetOnboardingState() {
        onboardingCompleted = false
        chatGPTSignedInChecked = false
        skydivePermissionsChecked = false
        showOnboardingManually = false
        let defaults = UserDefaults.standard
        defaults.removeObject(forKey: Self.onboardingCompletedKey)
        defaults.removeObject(forKey: Self.onboardingChatGPTSignedInKey)
        defaults.removeObject(forKey: Self.onboardingSkydiveReadyKey)
    }

    private func markOnboardingCompletedSilently() {
        onboardingCompleted = true
        UserDefaults.standard.set(true, forKey: Self.onboardingCompletedKey)
        if !chatGPTSignedInChecked {
            chatGPTSignedInChecked = true
        }
        if !skydivePermissionsChecked {
            skydivePermissionsChecked = true
        }
    }

    var menuBarTooltip: String {
        guard bridgeOnline, let st = status else {
            return "SkyBridge (Offline)"
        }
        if st.mode == "official" {
            return "SkyBridge · Official Direct"
        }
        if !st.customRouteReady {
            return L("SkyBridge · Routing inactive", "SkyBridge · 分流未生效")
        }
        let clean = st.upstream_url
            .replacingOccurrences(of: "http://", with: "")
            .replacingOccurrences(of: "https://", with: "")
        return "SkyBridge · \(clean)"
    }

    var menuBarSymbol: String {
        guard bridgeOnline, let st = status else {
            return "point.3.connected.trianglepath.dotted"
        }
        if needsFirstTimeBootstrap(st) || (st.mode == "custom" && !st.customRouteReady) {
            return "exclamationmark.shield.fill"
        }
        if st.mode == "official" {
            return "icloud.fill"
        }
        return st.upstream_healthy
            ? "point.3.filled.connected.trianglepath.dotted"
            : "point.3.connected.trianglepath.dotted"
    }

    func needsFirstTimeBootstrap(_ st: BridgeStatusResponse) -> Bool {
        let watchdogReady = st.route_watchdog_ready ?? st.system_route_installed
        return !watchdogReady || (st.cert_trusted == false)
    }

    var displayedTrajectoryCount: Int {
        if let apiCount = status?.trajectory_count, bridgeOnline {
            return apiCount
        }
        return trajectoryStore.sessions.count
    }

    func refreshStatus() async {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/status") else { return }
        var req = URLRequest(url: url)
        req.timeoutInterval = 1.4
        do {
            let (data, resp) = try await URLSession.shared.data(for: req)
            guard let http = resp as? HTTPURLResponse, http.statusCode == 200 else {
                bridgeOnline = false
                return
            }
            let decoded = try JSONDecoder().decode(BridgeStatusResponse.self, from: data)
            self.bridgeOnline = true
            self.status = decoded
            if !didReportInitialStatus {
                didReportInitialStatus = true
                let watchdogReady = decoded.route_watchdog_ready ?? decoded.system_route_installed
                let certTrusted = (decoded.cert_trusted == true)
                if !certTrusted && !watchdogReady {
                    // Fresh install or post-Full-Uninstall: neither CA nor Route Watchdog is installed.
                    // Clear stale onboarding completion so the First-Run Onboarding window opens cleanly.
                    if onboardingCompleted {
                        onboardingCompleted = false
                    }
                    UserDefaults.standard.removeObject(forKey: Self.onboardingCompletedKey)
                } else if !hadStoredOnboardingPreference
                    && !needsFirstTimeBootstrap(decoded)
                    && decoded.watchdog_update_required != true {
                    // Existing already-authorized users upgrading to this version skip forced onboarding.
                    markOnboardingCompletedSilently()
                }
                onInitialStatusLoaded?(decoded)
            }
            if !didSyncInitialURL {
                self.urlInput = decoded.upstream_url
                self.didSyncInitialURL = true
            }
            if !decoded.trace_dir.isEmpty {
                let resolvedPath = decoded.trace_dir.hasPrefix("/")
                    ? decoded.trace_dir
                    : "\(repoRoot)/\(decoded.trace_dir)"
                trajectoryStore.updateTraceRootIfNeeded(resolvedPath)
            }
        } catch {
            self.bridgeOnline = false
        }
    }

    func switchMode(to mode: String, customURL: String? = nil, presetName: String? = nil) async {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/switch") else { return }
        isSwitching = true
        bannerMessage = nil
        defer { isSwitching = false }

        var payload: [String: Any] = [
            "mode": mode,
            "relaunch_skydive": true
        ]
        if let customURL, !customURL.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            payload["upstream_url"] = customURL.trimmingCharacters(in: .whitespacesAndNewlines)
        }
        if let presetName, !presetName.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            payload["preset_name"] = presetName.trimmingCharacters(in: .whitespacesAndNewlines)
        }

        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.httpBody = try? JSONSerialization.data(withJSONObject: payload)
        req.timeoutInterval = 6.0

        do {
            let (_, resp) = try await URLSession.shared.data(for: req)
            if let http = resp as? HTTPURLResponse, http.statusCode == 200 {
                if let customURL {
                    self.urlInput = customURL
                }
                self.presetNameInput = ""
                await refreshStatus()
                if mode == "custom",
                   let st = self.status,
                   (st.route_watchdog_ready == false) && !st.system_route_installed && st.watchdog_update_required != true {
                    bannerMessage = L(
                        "Click \"Authorize\" above to install the on-demand route watchdog and local root CA.",
                        "请先点击上方「一键修复」安装按需路由守护与本地根证书，自定义分流将自动生效。"
                    )
                }
            } else {
                bannerMessage = L(
                    "Switch failed. Ensure the server URL starts with http:// or https://.",
                    "切换失败，请确认地址以 http:// 或 https:// 开头。"
                )
            }
        } catch {
            bannerMessage = L(
                "Cannot reach Bridge admin API: \(error.localizedDescription)",
                "无法连接 Bridge 控制面: \(error.localizedDescription)"
            )
        }
    }

    func removePreset(_ presetURL: String) async {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/presets") else { return }
        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.httpBody = try? JSONSerialization.data(withJSONObject: [
            "action": "remove",
            "url": presetURL
        ])
        _ = try? await URLSession.shared.data(for: req)
        await refreshStatus()
    }

    @discardableResult
    func launchLocalBridgeDaemon(silentIfMissing: Bool = false) -> Bool {
        if let existing = ownedBridgeProcess, existing.isRunning {
            return true
        }
        guard let binPath = resolveBundledBridgeBinary() else {
            if !silentIfMissing {
                bannerMessage = L(
                    "Bundled sky-bridge binary not found.",
                    "未找到内置 sky-bridge 可执行文件。"
                )
            }
            return false
        }
        let traceDir = trajectoryStore.traceRootURL.path
        try? FileManager.default.createDirectory(atPath: traceDir, withIntermediateDirectories: true)

        let logPath = bridgeLogFilePath
        if !FileManager.default.fileExists(atPath: logPath) {
            FileManager.default.createFile(atPath: logPath, contents: nil)
        }
        let logHandle = FileHandle(forWritingAtPath: logPath)
        logHandle?.seekToEndOfFile()

        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: binPath)
        let args = [
            "--split-tls-addr", "127.0.0.1:8443",
            "--socks5-addr", "127.0.0.1:1086",
            "--admin-addr", "127.0.0.1:8766",
            "--trace-dir", traceDir
        ]
        proc.arguments = args
        var env = ProcessInfo.processInfo.environment
        env["HOME"] = NSHomeDirectory()
        // Advertise local speech only for the packaged, supported helper pair.
        env.removeValue(forKey: "SKY_BRIDGE_BUNDLED_SPEECH")
        let helpers = Bundle.main.bundleURL.appendingPathComponent("Contents/Helpers")
        if #available(macOS 26.0, *),
           binPath == helpers.appendingPathComponent("sky-bridge").path,
           FileManager.default.isExecutableFile(atPath: helpers.appendingPathComponent("sky-bridge-speech").path) {
            env["SKY_BRIDGE_BUNDLED_SPEECH"] = "1"
        }
        if UserDefaults.standard.bool(forKey: "DisableLocalSpeech") {
            env["SKY_BRIDGE_SPEECH_PROFILE_URL"] = "off"
        }
        proc.environment = env
        if let logHandle {
            proc.standardOutput = logHandle
            proc.standardError = logHandle
        }

        do {
            try proc.run()
            self.ownedBridgeProcess = proc
            self.bannerMessage = nil
        } catch {
            self.bannerMessage = L(
                "Failed to start bundled Bridge daemon: \(error.localizedDescription)",
                "启动内置 Bridge 失败: \(error.localizedDescription)"
            )
            return false
        }

        Task {
            for _ in 0..<8 {
                try? await Task.sleep(nanoseconds: 250_000_000)
                await refreshStatus()
                if bridgeOnline { break }
            }
        }
        return true
    }

    func stopOwnedBridgeDaemon() {
        guard let proc = ownedBridgeProcess else { return }
        ownedBridgeProcess = nil
        if proc.isRunning {
            proc.terminate()
            // Give sky-bridge up to 600ms to send DISABLE to Route Watchdog cleanly
            let deadline = Date().addingTimeInterval(0.6)
            while proc.isRunning && Date() < deadline {
                Thread.sleep(forTimeInterval: 0.03)
            }
        }
    }

    nonisolated private static func runProcessSync(
        _ executable: String,
        args: [String],
        extraEnv: [String: String] = [:]
    ) -> (Int32, String) {
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: executable)
        proc.arguments = args
        if !extraEnv.isEmpty {
            var env = ProcessInfo.processInfo.environment
            for (k, v) in extraEnv {
                env[k] = v
            }
            proc.environment = env
        }
        let pipe = Pipe()
        proc.standardOutput = pipe
        proc.standardError = pipe
        do {
            try proc.run()
            proc.waitUntilExit()
            let data = pipe.fileHandleForReading.readDataToEndOfFile()
            let output = String(data: data, encoding: .utf8)?
                .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            return (proc.terminationStatus, output)
        } catch {
            return (-1, error.localizedDescription)
        }
    }

    nonisolated private static func resolveUserLoginKeychain(userHome: String) -> String {
        let (rc, out) = runProcessSync("/usr/bin/security", args: ["default-keychain", "-d", "user"])
        if rc == 0 {
            let trimmed = out
                .trimmingCharacters(in: .whitespacesAndNewlines)
                .trimmingCharacters(in: CharacterSet(charactersIn: "\""))
            if !trimmed.isEmpty && FileManager.default.fileExists(atPath: trimmed) {
                return trimmed
            }
        }
        return "\(userHome)/Library/Keychains/login.keychain-db"
    }

    nonisolated private static func isUserCancellation(_ text: String) -> Bool {
        let lower = text.lowercased()
        return lower.contains("cancel")
            || lower.contains("errsecusercanceled")
            || lower.contains("-128")
            || text.contains("取消")
    }

    private func finishPrivilegedRouteScript(
        action: String,
        reportedError: String?,
        resetOnboardingOnUninstall: Bool = false
    ) async {
        self.isRunningBootstrap = false
        self.bannerMessage = reportedError
        if resetOnboardingOnUninstall && action == "uninstall" && reportedError == nil {
            self.resetOnboardingState()
        }
        await self.refreshStatus()
        if self.shouldDisplayOnboarding
            || action == "bootstrap"
            || action == "on"
            || action == "init-cert"
            || action == "upgrade-watchdog" {
            self.onEnsureControlWindowVisible?()
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.15) { [weak self] in
                self?.focusControlWindow(center: false)
            }
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.35) { [weak self] in
                self?.focusControlWindow(center: false)
            }
        }
    }

    func runPrivilegedRouteScript(action: String) {
        guard let scriptPath = resolveRouteScriptPath() else {
            bannerMessage = L(
                "Bundled route helper script sky_bridge_route.sh not found.",
                "未找到内置路由引导脚本 sky_bridge_route.sh。"
            )
            return
        }
        if shouldDisplayOnboarding
            && (action == "bootstrap" || action == "on" || action == "init-cert" || action == "upgrade-watchdog") {
            onEnsureControlWindowVisible?()
        }
        isRunningBootstrap = true
        bannerMessage = nil

        let bridgeBin = resolveBundledBridgeBinary() ?? ""
        let userHome = NSHomeDirectory()
        let userName = NSUserName()
        let certDir = "\(userHome)/.local/share/sky-bridge-certs"
        let caCert = "\(certDir)/sky-bridge-ca.pem"
        let leafCert = "\(certDir)/chatgpt.com.pem"
        let watchdogAlreadyReady = (status?.route_watchdog_ready == true)

        Task.detached {
            func sq(_ s: String) -> String {
                "'" + s.replacingOccurrences(of: "'", with: "'\\''") + "'"
            }
            var finalError: String? = nil

            // Phase 1: Trust local Root CA in the interactive user Aqua GUI session.
            // macOS 14+ rejects `SecTrustSettingsSetTrustSettings` inside AppleScript
            // `with administrator privileges` ("no user interaction was possible").
            // Running `security add-trusted-cert` directly from the GUI app invokes the
            // native Touch ID / Keychain sheet cleanly in the user's login keychain.
            if action == "bootstrap" || action == "on" || action == "init-cert" {
                if !bridgeBin.isEmpty {
                    let (initRc, initOut) = Self.runProcessSync(
                        bridgeBin,
                        args: ["--init-certs", "--cert-dir", certDir],
                        extraEnv: ["HOME": userHome]
                    )
                    if initRc != 0 {
                        finalError = initOut.isEmpty
                            ? "Failed generating local TLS certificates (exit \(initRc))."
                            : initOut
                    }
                }

                if finalError == nil {
                    let (verifyRc, _) = Self.runProcessSync(
                        "/usr/bin/security",
                        args: ["verify-cert", "-c", leafCert, "-p", "ssl"]
                    )
                    if verifyRc != 0 {
                        await MainActor.run {
                            NSApplication.shared.activate(ignoringOtherApps: true)
                        }
                        let loginKeychain = Self.resolveUserLoginKeychain(userHome: userHome)
                        let (trustRc, trustOut) = Self.runProcessSync(
                            "/usr/bin/security",
                            args: ["add-trusted-cert", "-r", "trustRoot", "-k", loginKeychain, caCert]
                        )
                        if trustRc != 0 {
                            if Self.isUserCancellation(trustOut) {
                                await self.finishPrivilegedRouteScript(action: action, reportedError: nil)
                                return
                            }
                            finalError = trustOut.isEmpty
                                ? "Failed trusting local Root CA in login keychain (exit \(trustRc))."
                                : trustOut
                        }
                    }
                }
            }

            // Phase 2: Privileged LaunchDaemon / pf / hosts operations via AppleScript.
            let privilegedAction: String? = {
                if finalError != nil { return nil }
                switch action {
                case "init-cert":
                    return nil
                case "bootstrap", "on":
                    // Skip admin prompt if Route Watchdog is already installed and healthy.
                    return watchdogAlreadyReady ? nil : "install-watchdog"
                case "uninstall":
                    return "off"
                default:
                    return action
                }
            }()

            if let privAction = privilegedAction {
                let shellCmd = "SKY_BRIDGE_SKIP_CERT_TRUST=1 SKY_BRIDGE_USER=\(sq(userName)) SKY_BRIDGE_USER_HOME=\(sq(userHome)) SKY_BRIDGE_BIN=\(sq(bridgeBin)) /bin/bash \(sq(scriptPath)) \(sq(privAction))"
                let escapedForAppleScript = shellCmd
                    .replacingOccurrences(of: "\\", with: "\\\\")
                    .replacingOccurrences(of: "\"", with: "\\\"")
                let appleScriptSource = "do shell script \"\(escapedForAppleScript)\" with administrator privileges"

                var errDict: NSDictionary?
                let script = NSAppleScript(source: appleScriptSource)
                _ = script?.executeAndReturnError(&errDict)
                if let errText = errDict?[NSAppleScript.errorMessage] as? String {
                    if Self.isUserCancellation(errText) {
                        await self.finishPrivilegedRouteScript(action: action, reportedError: nil)
                        return
                    }
                    finalError = errText
                }
            }

            // Phase 3: On full uninstall, also remove user login keychain CA trust interactively.
            if action == "uninstall" && finalError == nil && FileManager.default.fileExists(atPath: caCert) {
                let (verifyRc, _) = Self.runProcessSync(
                    "/usr/bin/security",
                    args: ["verify-cert", "-c", leafCert, "-p", "ssl"]
                )
                if verifyRc == 0 {
                    await MainActor.run {
                        NSApplication.shared.activate(ignoringOtherApps: true)
                    }
                    _ = Self.runProcessSync("/usr/bin/security", args: ["remove-trusted-cert", caCert])
                }
            }

            await self.finishPrivilegedRouteScript(
                action: action,
                reportedError: finalError,
                resetOnboardingOnUninstall: true
            )
        }
    }

    func openSkydiveApp() async {
        if let url = URL(string: "\(adminBaseURL)/admin/v1/open-client") {
            var req = URLRequest(url: url)
            req.httpMethod = "POST"
            req.timeoutInterval = 3.0
            if let (_, resp) = try? await URLSession.shared.data(for: req),
               let http = resp as? HTTPURLResponse, http.statusCode == 200 {
                return
            }
        }
        // Fallback: open Skydive.app directly via NSWorkspace if Bridge admin endpoint is offline
        let candidates = [
            "/Applications/Skydive.app",
            "\(NSHomeDirectory())/Applications/Skydive.app",
            "\(NSHomeDirectory())/.codex/skydive/Skydive.app"
        ]
        if let path = candidates.first(where: { FileManager.default.fileExists(atPath: $0) }) {
            NSWorkspace.shared.open(URL(fileURLWithPath: path))
        } else {
            bannerMessage = L(
                "Skydive.app not found (install Skydive via ChatGPT / Codex first).",
                "未找到 Skydive.app（请先通过 ChatGPT / Codex 安装 Skydive）。"
            )
        }
    }

    func openTraceFolder() {
        let path = trajectoryStore.traceRootURL.path
        try? FileManager.default.createDirectory(atPath: path, withIntermediateDirectories: true)
        NSWorkspace.shared.open(URL(fileURLWithPath: path))
    }

    func openBridgeLog() {
        let url = URL(fileURLWithPath: bridgeLogFilePath)
        if FileManager.default.fileExists(atPath: url.path) {
            NSWorkspace.shared.open(url)
        } else {
            NSWorkspace.shared.open(url.deletingLastPathComponent())
        }
    }

    func focusControlWindow(center: Bool = true) {
        NSApplication.shared.activate(ignoringOtherApps: true)
        let bringToFront: () -> Bool = {
            var found = false
            for window in NSApplication.shared.windows where window.identifier?.rawValue.contains("control") == true || window.title == "SkyBridge" {
                if window.isMiniaturized {
                    window.deminiaturize(nil)
                }
                if center {
                    window.center()
                }
                window.makeKeyAndOrderFront(nil)
                window.orderFrontRegardless()
                found = true
            }
            if found {
                NSApplication.shared.activate(ignoringOtherApps: true)
            }
            return found
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.08) {
            if !bringToFront() {
                DispatchQueue.main.asyncAfter(deadline: .now() + 0.20) {
                    _ = bringToFront()
                }
            }
        }
    }

    func focusTrajectoryWindow() {
        trajectoryStore.reloadSessions()
        NSApplication.shared.activate(ignoringOtherApps: true)
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.08) {
            for window in NSApplication.shared.windows where window.title.contains("轨迹") || window.title.contains("Trajector") || window.identifier?.rawValue.contains("trajectories") == true || window.styleMask.contains(.titled) {
                window.makeKeyAndOrderFront(nil)
            }
        }
    }
}

// MARK: - Root Container Switching Onboarding & Main Control Panel

struct BridgeRootView: View {
    @ObservedObject var vm: BridgeViewModel

    var body: some View {
        Group {
            if vm.shouldDisplayOnboarding {
                OnboardingView(vm: vm)
                    .transition(.opacity)
            } else {
                BridgePopoverView(vm: vm)
                    .transition(.opacity)
            }
        }
        .animation(.easeInOut(duration: 0.2), value: vm.shouldDisplayOnboarding)
    }
}

// MARK: - Apple Control Center Style Menu Bar Popover

struct BridgePopoverView: View {
    @ObservedObject var vm: BridgeViewModel
    @ObservedObject private var l10n = AppLocalization.shared
    @Environment(\.openWindow) private var openWindow

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            if !vm.bridgeOnline {
                offlineHeaderSection
                offlineCard
            } else if let st = vm.status {
                if vm.needsFirstTimeBootstrap(st) || st.watchdog_update_required == true {
                    authRevokedWarningStrip(st: st)
                }

                vpnHeroSwitchCard(st: st)
                if st.mode == "custom", !st.customRouteReady, !vm.needsFirstTimeBootstrap(st),
                   let reason = st.route_error, !reason.isEmpty {
                    Label(reason, systemImage: "exclamationmark.triangle.fill")
                        .font(.caption)
                        .foregroundStyle(.orange)
                        .lineLimit(3)
                        .help(reason)
                }
                customEndpointCard(st: st)
            }

            trajectoryLauncherCard

            if let msg = vm.bannerMessage {
                Label(msg, systemImage: "exclamationmark.circle.fill")
                    .font(.caption)
                    .foregroundStyle(.orange)
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.horizontal, 2)
            }

            footerBar
        }
        .padding(13)
        .frame(width: 368)
    }

    // MARK: - Offline Compact Header

    private var offlineHeaderSection: some View {
        HStack(spacing: 10) {
            ZStack {
                Circle()
                    .fill(Color.secondary.opacity(0.16))
                    .frame(width: 30, height: 30)
                Image(systemName: vm.menuBarSymbol)
                    .symbolRenderingMode(.hierarchical)
                    .font(.system(size: 14, weight: .semibold))
                    .foregroundStyle(.secondary)
            }

            VStack(alignment: .leading, spacing: 1) {
                Text("SkyBridge")
                    .font(.headline)
                Text(l10n.text("Bundled daemon not running", "内置守护进程未启动"))
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }

            Spacer()

            HStack(spacing: 5) {
                Circle()
                    .fill(Color.secondary)
                    .frame(width: 6.5, height: 6.5)
                Text(l10n.text("Offline", "离线"))
                    .font(.caption2.weight(.medium))
                    .foregroundStyle(.secondary)
            }
            .padding(.horizontal, 8)
            .padding(.vertical, 3.5)
            .background(.quaternary.opacity(0.6), in: Capsule())
        }
    }

    // MARK: - VPN-Style Hero Power Switch Card (ON = Custom Server, OFF = Official OpenAI)

    private func vpnHeroSwitchCard(st: BridgeStatusResponse) -> some View {
        let isCustomOn = (st.mode == "custom")
        let title: String = {
            if !isCustomOn { return l10n.text("Official OpenAI Direct", "官方 OpenAI 直连") }
            if !st.customRouteReady { return l10n.text("Routing inactive", "自定义分流未生效") }
            return l10n.text("Custom Server Active", "自定义 Server 已开启")
        }()
        let pillText: String = {
            if !isCustomOn { return "OFF" }
            if vm.needsFirstTimeBootstrap(st) { return l10n.text("Setup", "待初始化") }
            if !st.customRouteReady {
                return st.route_error == nil
                    ? l10n.text("Pending", "等待路由")
                    : l10n.text("Failed", "路由失败")
            }
            if st.upstream_healthy {
                return st.upstream_rtt_ms.map { String(format: "%.1f ms", $0) } ?? "ON"
            }
            return l10n.text("Waiting", "等待服务")
        }()
        let pillColor: Color = {
            if !isCustomOn { return .secondary }
            return st.customRouteReady && st.upstream_healthy ? .green : .orange
        }()

        return MenuControlCard {
            HStack(spacing: 13) {
                Button {
                    if isCustomOn {
                        Task { await vm.switchMode(to: "official") }
                    } else {
                        Task { await vm.switchMode(to: "custom", customURL: vm.urlInput) }
                    }
                } label: {
                    ZStack {
                        // Outer soft halo ring
                        Circle()
                            .fill(isCustomOn ? Color.accentColor.opacity(0.18) : Color.secondary.opacity(0.08))
                            .frame(width: 72, height: 72)

                        // Main tactile circular power orb
                        Circle()
                            .fill(isCustomOn ? Color.accentColor : Color(nsColor: .controlBackgroundColor))
                            .frame(width: 60, height: 60)
                            .overlay(
                                Circle()
                                    .strokeBorder(
                                        isCustomOn ? Color.white.opacity(0.24) : Color.primary.opacity(0.14),
                                        lineWidth: 1.2
                                    )
                            )
                            .shadow(
                                color: isCustomOn ? Color.accentColor.opacity(0.35) : Color.black.opacity(0.08),
                                radius: isCustomOn ? 8 : 3,
                                y: isCustomOn ? 3 : 1
                            )

                        if vm.isSwitching {
                            ProgressView()
                                .controlSize(.small)
                                .tint(isCustomOn ? .white : .secondary)
                        } else {
                            Image(systemName: "power")
                                .font(.system(size: 23, weight: .semibold))
                                .foregroundStyle(isCustomOn ? Color.white : Color.secondary)
                        }
                    }
                    .animation(.spring(response: 0.26, dampingFraction: 0.78), value: isCustomOn)
                }
                .buttonStyle(.plain)
                .disabled(vm.isSwitching)
                .help(isCustomOn
                      ? l10n.text("Turn off custom routing and return to official OpenAI", "点击关闭自定义代理，切回官方 OpenAI 直连")
                      : l10n.text("Turn on routing to your custom Agent Server", "点击开启自定义 Agent Server 代理"))

                VStack(alignment: .leading, spacing: 3) {
                    HStack(alignment: .center, spacing: 6) {
                        Text(title)
                            .font(.subheadline.weight(.semibold))
                            .lineLimit(1)

                        Spacer(minLength: 4)

                        Text(pillText)
                            .font(.caption2.monospacedDigit().weight(.semibold))
                            .foregroundStyle(pillColor)
                            .padding(.horizontal, 7)
                            .padding(.vertical, 2)
                            .background(pillColor.opacity(0.14), in: Capsule())
                    }

                    Text(isCustomOn
                         ? st.upstream_url
                         : (st.system_route_installed
                            ? l10n.text("chatgpt.com:443 (L4 Passthrough)", "chatgpt.com:443 (L4 原生直通)")
                            : l10n.text("chatgpt.com:443 (Direct · No hosts)", "chatgpt.com:443 (系统直连 · 零 hosts 残留)")))
                        .font(.caption.monospaced())
                        .foregroundStyle(.secondary)
                        .lineLimit(1)
                        .truncationMode(.middle)

                    Text(isCustomOn
                         ? l10n.text("Click to return to Official OpenAI", "点击大开关关闭并切回官方 OpenAI")
                         : l10n.text("Click to route to Custom Server", "点击大开关切入自定义 Agent Server"))
                        .font(.caption2)
                        .foregroundStyle(.tertiary)
                        .lineLimit(1)
                }
            }
            .padding(.vertical, 2)
        }
    }

    // MARK: - Non-Intrusive Auth Revoked / Update Warning Strip

    private func authRevokedWarningStrip(st: BridgeStatusResponse) -> some View {
        let upgrade = st.watchdog_update_required == true
        let message: String = {
            if upgrade {
                return l10n.text("Route Watchdog update required", "路由守护进程需要更新")
            }
            let missingCert = (st.cert_trusted == false)
            let missingWatchdog = !(st.route_watchdog_ready ?? st.system_route_installed)
            if missingCert && missingWatchdog {
                return l10n.text("Local CA & Route authorization missing", "本地根证书与路由授权未生效")
            } else if missingCert {
                return l10n.text("Local TLS Root CA is not trusted", "本地 TLS 根证书信任已失效")
            } else {
                return l10n.text("On-demand Route Watchdog not installed", "按需路由守护进程未安装")
            }
        }()

        return HStack(spacing: 8) {
            Image(systemName: "exclamationmark.shield.fill")
                .font(.subheadline)
                .foregroundStyle(.orange)

            Text(message)
                .font(.caption.weight(.medium))
                .foregroundStyle(.primary)
                .lineLimit(1)
                .truncationMode(.tail)

            Spacer(minLength: 4)

            Button {
                vm.runPrivilegedRouteScript(action: upgrade ? "upgrade-watchdog" : "bootstrap")
            } label: {
                if vm.isRunningBootstrap {
                    ProgressView().controlSize(.mini)
                } else {
                    Text(upgrade ? l10n.text("Update", "更新") : l10n.text("Authorize", "一键修复"))
                }
            }
            .buttonStyle(.borderedProminent)
            .controlSize(.mini)
            .disabled(vm.isRunningBootstrap)

            Button {
                withAnimation(.easeInOut(duration: 0.2)) {
                    vm.reopenOnboarding()
                }
            } label: {
                Image(systemName: "checklist")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }
            .buttonStyle(.plain)
            .help(l10n.text("Open Setup Checklist / Onboarding…", "打开初始化配置向导…"))
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 7)
        .background(Color.orange.opacity(0.11), in: RoundedRectangle(cornerRadius: 9, style: .continuous))
        .overlay(
            RoundedRectangle(cornerRadius: 9, style: .continuous)
                .strokeBorder(Color.orange.opacity(0.28), lineWidth: 0.5)
        )
    }

    // MARK: - Offline State

    private var offlineCard: some View {
        MenuControlCard {
            VStack(alignment: .leading, spacing: 9) {
                Label(l10n.text("Local Bridge API (127.0.0.1:8766) Offline", "本地 Bridge 控制面 (127.0.0.1:8766) 未运行"), systemImage: "bolt.slash")
                    .font(.subheadline.weight(.medium))
                Text(l10n.text("You can still inspect archived trajectories locally, or launch the bundled Bridge daemon now.", "您仍可直接查看本地归档的历史轨迹，或一键拉起内置守护进程。"))
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Button {
                    vm.launchLocalBridgeDaemon()
                } label: {
                    Text(l10n.text("Start Bundled Bridge Daemon", "启动内置 Bridge 守护进程"))
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.regular)
            }
        }
    }

    // MARK: - Custom Agent Server URL & Presets Card

    private func customEndpointCard(st: BridgeStatusResponse) -> some View {
        let isCustomOn = (st.mode == "custom")
        return MenuControlCard {
            VStack(alignment: .leading, spacing: 8) {
                HStack {
                    Text(l10n.text("Custom Connection (Auto-Detected)", "自定义连接（自动检测）"))
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Spacer()
                    if isCustomOn {
                        HStack(spacing: 4) {
                            Circle()
                                .fill(st.upstream_healthy ? Color.green : Color.orange)
                                .frame(width: 6, height: 6)
                            Text(st.upstream_healthy
                                 ? l10n.text("Server reachable", "服务可达")
                                 : l10n.text("Waiting", "等待启动"))
                                .font(.caption2.monospacedDigit())
                                .foregroundStyle(st.upstream_healthy ? .green : .orange)
                        }
                    } else {
                        Text(l10n.text("Standby", "待开启"))
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }

                HStack(spacing: 6) {
                    TextField(l10n.text("http://127.0.0.1:8765 or https://agent.example.com", "http://127.0.0.1:8765 或 https://agent.example.com"), text: $vm.urlInput)
                        .textFieldStyle(.roundedBorder)
                        .font(.caption.monospaced())
                        .onSubmit {
                            Task { await vm.switchMode(to: "custom", customURL: vm.urlInput, presetName: vm.presetNameInput) }
                        }

                    Button(l10n.text("Apply", "应用")) {
                        Task { await vm.switchMode(to: "custom", customURL: vm.urlInput, presetName: vm.presetNameInput) }
                    }
                    .buttonStyle(.borderedProminent)
                    .controlSize(.small)
                    .disabled(vm.isSwitching)
                }

                if !st.presets.isEmpty {
                    Divider()

                    VStack(alignment: .leading, spacing: 4) {
                        ForEach(st.presets) { preset in
                            let isCurrent = (st.upstream_url == preset.url)
                            HStack(spacing: 8) {
                                Button {
                                    vm.urlInput = preset.url
                                    Task { await vm.switchMode(to: "custom", customURL: preset.url) }
                                } label: {
                                    HStack(spacing: 8) {
                                        Image(systemName: isCurrent && isCustomOn ? "checkmark.circle.fill" : "circle")
                                            .symbolRenderingMode(.hierarchical)
                                            .foregroundStyle(isCurrent && isCustomOn ? Color.accentColor : .secondary)
                                            .font(.subheadline)

                                        VStack(alignment: .leading, spacing: 1) {
                                            HStack(spacing: 5) {
                                                Text(preset.name)
                                                    .font(.caption.weight(isCurrent ? .semibold : .regular))
                                                    .foregroundStyle(.primary)
                                                    .lineLimit(1)
                                                if !preset.kindLabel.isEmpty {
                                                    Text(preset.kindLabel)
                                                        .font(.caption2.weight(.medium))
                                                        .foregroundStyle(.secondary)
                                                        .padding(.horizontal, 5)
                                                        .padding(.vertical, 1)
                                                        .background(Color.secondary.opacity(0.12), in: Capsule())
                                                }
                                            }
                                            Text(preset.url)
                                                .font(.caption2.monospaced())
                                                .foregroundStyle(.secondary)
                                                .lineLimit(1)
                                        }
                                        Spacer()
                                    }
                                    .contentShape(Rectangle())
                                }
                                .buttonStyle(.plain)

                                if st.presets.count > 1 && !isCurrent {
                                    Button {
                                        Task { await vm.removePreset(preset.url) }
                                    } label: {
                                        Image(systemName: "minus.circle")
                                            .font(.caption)
                                            .foregroundStyle(.tertiary)
                                    }
                                    .buttonStyle(.plain)
                                    .help(l10n.text("Remove this preset", "移除此预设"))
                                }
                            }
                            .padding(.vertical, 1)
                        }
                    }
                }
            }
        }
        .opacity(isCustomOn ? 1.0 : 0.72)
        .animation(.easeInOut(duration: 0.18), value: isCustomOn)
    }

    // MARK: - Historical Trajectory Window Launcher Card

    private var trajectoryLauncherCard: some View {
        Button {
            openWindow(id: "trajectories")
            vm.focusTrajectoryWindow()
        } label: {
            MenuControlCard {
                HStack(spacing: 10) {
                    ControlIconWell(symbol: "clock.arrow.circlepath", tint: .teal)

                    VStack(alignment: .leading, spacing: 1) {
                        Text(l10n.text("Trajectory Inspector", "历史轨迹检视器"))
                            .font(.subheadline.weight(.medium))
                            .foregroundStyle(.primary)
                        Text(l10n.text(
                            "\(vm.displayedTrajectoryCount) archived sessions · Frame & request replay",
                            "已归档 \(vm.displayedTrajectoryCount) 条会话 · 屏幕抽帧与模型请求回放"
                        ))
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }

                    Spacer()

                    Image(systemName: "chevron.right")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.tertiary)
                }
            }
        }
        .buttonStyle(.plain)
        .keyboardShortcut("h", modifiers: [.command])
    }

    // MARK: - Footer Bar

    private var footerBar: some View {
        HStack(spacing: 8) {
            if let st = vm.status, vm.bridgeOnline {
                HStack(spacing: 5) {
                    Image(systemName: "lock.shield")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                    Text(st.active_vault_profile)
                        .font(.caption2.monospaced())
                        .foregroundStyle(.secondary)
                        .lineLimit(1)
                        .truncationMode(.middle)
                    Text("·")
                        .font(.caption2)
                        .foregroundStyle(.tertiary)
                    let watchdogReady = st.route_watchdog_ready ?? st.system_route_installed
                    let routeBadge: (String, Color) = {
                        if !watchdogReady { return (l10n.text("Setup needed", "未初始化"), .orange) }
                        if st.cert_trusted == false { return (l10n.text("CA untrusted", "证书未信"), .orange) }
                        if st.mode == "custom" {
                            return st.system_route_installed
                                ? (l10n.text("Routing active", "分流生效中"), .secondary)
                                : (l10n.text("Waiting route", "等待路由"), .orange)
                        }
                        return st.system_route_installed
                            ? (l10n.text("Route ready", "分流就绪"), .secondary)
                            : (l10n.text("Watchdog ready", "守护就绪"), .secondary)
                    }()
                    Text(routeBadge.0)
                        .font(.caption2)
                        .foregroundStyle(routeBadge.1)
                        .lineLimit(1)
                }
            } else {
                Text("SkyBridge v0.1")
                    .font(.caption2)
                    .foregroundStyle(.tertiary)
            }

            Spacer()

            Button {
                Task { await vm.openSkydiveApp() }
            } label: {
                Label(l10n.text("Open Skydive", "打开 Skydive"), systemImage: "arrow.up.forward.app")
                    .font(.caption2.weight(.medium))
            }
            .buttonStyle(.bordered)
            .controlSize(.mini)
            .help(l10n.text("Launch or focus Skydive.app", "直接打开并唤起 Skydive.app"))

            Menu {
                Button {
                    Task { await vm.openSkydiveApp() }
                } label: {
                    Label(l10n.text("Open Skydive.app", "打开 Skydive.app"), systemImage: "arrow.up.forward.app")
                }

                Button {
                    openWindow(id: "trajectories")
                    vm.focusTrajectoryWindow()
                } label: {
                    Label(l10n.text("Open Trajectory Inspector…", "打开历史轨迹检视器…"), systemImage: "clock.arrow.circlepath")
                }

                Button {
                    vm.openTraceFolder()
                } label: {
                    Label(l10n.text("Reveal Trajectories in Finder", "在 Finder 中显示轨迹目录"), systemImage: "folder")
                }

                Button {
                    vm.openBridgeLog()
                } label: {
                    Label(l10n.text("View Bridge Logs", "查看 Bridge 运行日志"), systemImage: "doc.text")
                }

                Divider()

                Menu {
                    ForEach(AppLanguage.allCases) { lang in
                        Button {
                            l10n.language = lang
                        } label: {
                            if l10n.language == lang {
                                Label(lang.displayName, systemImage: "checkmark")
                            } else {
                                Text(lang.displayName)
                            }
                        }
                    }
                } label: {
                    Label(l10n.text("Language (语言)", "语言 (Language)"), systemImage: "globe")
                }

                Button {
                    vm.toggleLoginItem()
                } label: {
                    Label(
                        vm.loginItemEnabled
                            ? l10n.text("Disable Launch at Login", "取消登录时自动启动")
                            : l10n.text("Enable Launch at Login", "开启登录时自动启动"),
                        systemImage: vm.loginItemEnabled ? "checkmark.circle.fill" : "sunrise"
                    )
                }

                Button {
                    withAnimation(.easeInOut(duration: 0.2)) {
                        vm.reopenOnboarding()
                    }
                } label: {
                    Label(l10n.text("Setup Checklist / Onboarding…", "初始化配置向导…"), systemImage: "checklist")
                }

                Button {
                    vm.runPrivilegedRouteScript(action: "bootstrap")
                } label: {
                    Label(l10n.text("One-Click Setup (CA & Route)…", "一键初始化证书与系统分流…"), systemImage: "wand.and.stars")
                }

                if (vm.status?.boot_route_daemon_installed == true) || (vm.status?.system_route_installed == true) || (vm.status?.route_watchdog_ready == true) {
                    Button {
                        vm.runPrivilegedRouteScript(action: "off")
                    } label: {
                        Label(l10n.text("Disable Route & Watchdog…", "卸载系统路由与按需守护…"), systemImage: "network.slash")
                    }
                }

                Button(role: .destructive) {
                    vm.runPrivilegedRouteScript(action: "uninstall")
                } label: {
                    Label(l10n.text("Full Uninstall (Remove Local CA)…", "彻底卸载（含移除本地根证书）…"), systemImage: "trash")
                }

                Divider()

                Button(role: .destructive) {
                    vm.stopOwnedBridgeDaemon()
                    NSApplication.shared.terminate(nil)
                } label: {
                    Label(l10n.text("Quit SkyBridge", "退出 SkyBridge"), systemImage: "power")
                }
            } label: {
                Image(systemName: "ellipsis.circle")
                    .font(.system(size: 14))
                    .foregroundStyle(.secondary)
            }
            .menuStyle(.borderlessButton)
            .menuIndicator(.hidden)
            .fixedSize()
        }
        .padding(.top, 2)
    }
}

// MARK: - Apple Control Center Card & Icon Well Primitives

struct MenuControlCard<Content: View>: View {
    @ViewBuilder let content: Content

    var body: some View {
        content
            .padding(10)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background(
                Color(nsColor: .controlBackgroundColor).opacity(0.68),
                in: RoundedRectangle(cornerRadius: 11, style: .continuous)
            )
            .overlay(
                RoundedRectangle(cornerRadius: 11, style: .continuous)
                    .strokeBorder(Color(nsColor: .separatorColor).opacity(0.45), lineWidth: 0.5)
            )
    }
}

struct ControlIconWell: View {
    let symbol: String
    let tint: Color

    var body: some View {
        ZStack {
            Circle()
                .fill(tint.gradient)
                .frame(width: 26, height: 26)
            Image(systemName: symbol)
                .font(.system(size: 12, weight: .semibold))
                .foregroundStyle(.white)
        }
    }
}

// MARK: - App Delegate for Lifecycle, Reopen & `--open-trajectories`

final class BridgeAppDelegate: NSObject, NSApplicationDelegate {
    var onAutoOpenTrajectories: (() -> Void)?
    var onOpenControlWindow: (() -> Void)?
    var onTerminateCleanup: (() -> Void)?
    var didWireHooks = false

    private var pendingOpenControl = false
    private var pendingOpenTrajectories = false
    private var didFinishLaunching = false
    private var shouldAutoOpenOnFirstTimeSetup = false
    private var didEvaluateInitialSetupWindow = false
    private var pendingInitialNeedsSetup: Bool?

    private func isLaunchedAsLoginItem() -> Bool {
        guard let event = NSAppleEventManager.shared().currentAppleEvent,
              event.eventID == kAEOpenApplication,
              let prop = event.paramDescriptor(forKeyword: keyAEPropData) else {
            return false
        }
        return prop.enumCodeValue == keyAELaunchedAsLogInItem
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        didFinishLaunching = true
        NSApplication.shared.setActivationPolicy(.accessory)
        let args = CommandLine.arguments
        if args.contains("--open-trajectories") {
            requestOpenTrajectories()
        } else if !args.contains("--background") && !isLaunchedAsLoginItem() {
            // Show the standalone control window on launch only when first-time setup
            // (or a Route Watchdog upgrade) is still required; once initialized, stay
            // cleanly in the menu bar.
            shouldAutoOpenOnFirstTimeSetup = true
        }
        if let pending = pendingInitialNeedsSetup {
            pendingInitialNeedsSetup = nil
            handleInitialStatusIfNeeded(needsSetup: pending)
        }
    }

    func handleInitialStatusIfNeeded(needsSetup: Bool) {
        if !didFinishLaunching {
            pendingInitialNeedsSetup = needsSetup
            return
        }
        guard shouldAutoOpenOnFirstTimeSetup, !didEvaluateInitialSetupWindow else { return }
        didEvaluateInitialSetupWindow = true
        if needsSetup {
            requestOpenControlWindow()
        }
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        requestOpenControlWindow()
        return true
    }

    func requestOpenControlWindow() {
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.15) { [weak self] in
            guard let self else { return }
            if let opener = self.onOpenControlWindow {
                opener()
            } else {
                self.pendingOpenControl = true
            }
        }
    }

    func requestOpenTrajectories() {
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.20) { [weak self] in
            guard let self else { return }
            if let opener = self.onAutoOpenTrajectories {
                opener()
            } else {
                self.pendingOpenTrajectories = true
            }
        }
    }

    func flushPendingActions() {
        if pendingOpenTrajectories, let opener = onAutoOpenTrajectories {
            pendingOpenTrajectories = false
            opener()
        } else if pendingOpenControl, let opener = onOpenControlWindow {
            pendingOpenControl = false
            opener()
        }
    }

    func applicationWillTerminate(_ notification: Notification) {
        onTerminateCleanup?()
    }
}

@main
struct SkyBridgeMenuBarApp: App {
    @NSApplicationDelegateAdaptor(BridgeAppDelegate.self) private var appDelegate
    @StateObject private var viewModel = BridgeViewModel()
    @Environment(\.openWindow) private var openWindow

    var body: some Scene {
        scheduleInitialHookWiringIfNeeded()
        return scenes
    }

    @SceneBuilder
    private var scenes: some Scene {
        MenuBarExtra {
            BridgeRootView(vm: viewModel)
                .onAppear {
                    wireAppDelegateHooks()
                }
        } label: {
            Image(systemName: viewModel.menuBarSymbol)
                .accessibilityLabel("SkyBridge")
                .help(viewModel.menuBarTooltip)
                .onAppear {
                    wireAppDelegateHooks()
                }
        }
        .menuBarExtraStyle(.window)

        Window("SkyBridge", id: "control") {
            BridgeRootView(vm: viewModel)
                .background(Color(nsColor: .windowBackgroundColor))
                .onAppear {
                    wireAppDelegateHooks()
                }
        }
        .windowResizability(.contentSize)

        Window("SkyBridge Trajectories", id: "trajectories") {
            TrajectoryWindowView(store: viewModel.trajectoryStore)
                .frame(minWidth: 960, idealWidth: 1160, minHeight: 620, idealHeight: 740)
                .onAppear {
                    wireAppDelegateHooks()
                }
        }
        .defaultSize(width: 1160, height: 740)
        .windowToolbarStyle(.unified)
    }

    private func scheduleInitialHookWiringIfNeeded() {
        guard !appDelegate.didWireHooks else { return }
        let delegate = appDelegate
        let vm = viewModel
        let opener = openWindow
        DispatchQueue.main.async {
            Self.wireAppDelegateHooks(delegate: delegate, vm: vm, opener: opener)
        }
    }

    private func wireAppDelegateHooks() {
        Self.wireAppDelegateHooks(delegate: appDelegate, vm: viewModel, opener: openWindow)
    }

    @MainActor
    private static func wireAppDelegateHooks(
        delegate: BridgeAppDelegate,
        vm: BridgeViewModel,
        opener: OpenWindowAction
    ) {
        delegate.didWireHooks = true
        if delegate.onTerminateCleanup == nil {
            delegate.onTerminateCleanup = {
                MainActor.assumeIsolated {
                    vm.stopOwnedBridgeDaemon()
                }
            }
        }
        if delegate.onOpenControlWindow == nil {
            delegate.onOpenControlWindow = {
                MainActor.assumeIsolated {
                    let alreadyVisible = NSApplication.shared.windows.contains {
                        ($0.identifier?.rawValue.contains("control") == true || $0.title == "SkyBridge") && $0.isVisible
                    }
                    opener(id: "control")
                    vm.focusControlWindow(center: !alreadyVisible)
                }
            }
        }
        if delegate.onAutoOpenTrajectories == nil {
            delegate.onAutoOpenTrajectories = {
                opener(id: "trajectories")
                Task { @MainActor in
                    vm.focusTrajectoryWindow()
                }
            }
        }
        if vm.onInitialStatusLoaded == nil {
            vm.onInitialStatusLoaded = { [weak vm] st in
                guard let vm else { return }
                let needsSetup = vm.shouldDisplayOnboarding || vm.needsFirstTimeBootstrap(st) || st.watchdog_update_required == true
                delegate.handleInitialStatusIfNeeded(needsSetup: needsSetup)
            }
        }
        if vm.onInitialOnboardingFallback == nil {
            vm.onInitialOnboardingFallback = {
                delegate.handleInitialStatusIfNeeded(needsSetup: true)
            }
        }
        if vm.onEnsureControlWindowVisible == nil {
            vm.onEnsureControlWindowVisible = {
                delegate.requestOpenControlWindow()
            }
        }
        if let existing = vm.status {
            let needsSetup = vm.shouldDisplayOnboarding || vm.needsFirstTimeBootstrap(existing) || existing.watchdog_update_required == true
            delegate.handleInitialStatusIfNeeded(needsSetup: needsSetup)
        } else if vm.consumePendingOnboardingFallbackIfNeeded() {
            delegate.handleInitialStatusIfNeeded(needsSetup: true)
        }
        delegate.flushPendingActions()
    }
}
