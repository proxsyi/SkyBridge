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
        case "codex": return "ChatGPT"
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
    let profile_stopped: Bool?
    let guardian_profile: String?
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

    var keyError: String? {
        switch upstream_error {
        case "API key required": return "API key required"
        case "API key rejected": return "API key rejected"
        case "Cannot access saved API key": return "Check Keychain access"
        default: return nil
        }
    }

    /// Matches the bridge's fixed limit message, which is never shown as is.
    var usageLimited: Bool {
        upstream_error == "Your limits have been reached. Switch models in SkyBridge Settings."
    }

    var unhealthyLabel: String {
        usageLimited ? "Limit reached" : (keyError ?? "Waiting")
    }

    var customRouteReady: Bool {
        mode == "custom" && system_route_installed && cert_trusted != false && route_watchdog_ready != false
    }
}

@MainActor
final class BridgeViewModel: ObservableObject {
    @Published var bridgeOnline: Bool = false
    @Published var status: BridgeStatusResponse?
    @Published var urlInput: String = "" {
        didSet { if oldValue != urlInput { profileKey = "" } }
    }
    @Published var profileKey = ""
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
            bannerMessage = "Failed to update Launch at Login (move SkyBridge.app to /Applications and retry): \(error.localizedDescription)"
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
            return "SkyBridge · Routing inactive"
        }
        let clean = st.upstream_url
            .replacingOccurrences(of: "http://", with: "")
            .replacingOccurrences(of: "https://", with: "")
            .replacingOccurrences(of: "ws://", with: "")
        return "SkyBridge · \(clean)"
    }

    var menuBarSymbol: String {
        guard bridgeOnline, let st = status else {
            return "point.3.connected.trianglepath.dotted"
        }
        if st.profile_stopped == true { return "stop.circle.fill" }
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

    func stopProfiles() async {
        let failure = "Stop not confirmed. End the session in Skydive."
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/profile-stop"),
              ["http", "https"].contains(url.scheme?.lowercased() ?? ""),
              ["127.0.0.1", "::1", "[::1]", "localhost"].contains(url.host?.lowercased() ?? "")
        else { bannerMessage = failure; return }
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.timeoutInterval = 2
        request.setValue("1", forHTTPHeaderField: "X-SkyBridge-Stop")
        do {
            let (_, response) = try await URLSession.shared.data(for: request, delegate: RejectRedirects())
            guard let http = response as? HTTPURLResponse, http.url == url, http.statusCode == 202 else {
                bannerMessage = failure
                return
            }
            bannerMessage = "Stop requested. Actions already sent may still finish."
            await refreshStatus()
        } catch {
            bannerMessage = failure
        }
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

    // Only the signed bundle's own helper receives key material, over stdin.
    private func updateProfileKey(url: String, key: String) async -> Bool {
        let binary = Bundle.main.bundleURL.appendingPathComponent("Contents/Helpers/sky-bridge")
        let result = await Task.detached(priority: .userInitiated) { () -> Int32 in
            guard key.utf8.count <= 4096, url.utf8.count <= 2048,
                  let data = try? JSONEncoder().encode(["url": url, "key": key]) else { return 2 }
            let helper = Process()
            helper.executableURL = binary
            helper.arguments = ["--profile-key-stdin"]
            let pipe = Pipe()
            helper.standardInput = pipe
            helper.standardOutput = FileHandle.nullDevice
            helper.standardError = FileHandle.nullDevice
            let writer = pipe.fileHandleForWriting
            guard fcntl(writer.fileDescriptor, F_SETNOSIGPIPE, 1) != -1 else { return 4 }
            do {
                try helper.run()
                try writer.write(contentsOf: data)
                try writer.close()
                helper.waitUntilExit()
                return helper.terminationReason == .exit ? helper.terminationStatus : 4
            } catch {
                try? writer.close()
                if helper.isRunning { helper.terminate() }
                return 4
            }
        }.value
        switch result {
        case 0: return true
        case 2: bannerMessage = "Enter a valid local OpenAI-compatible profile URL and key."
        case 3: bannerMessage = "API key rejected. Check the key for this profile."
        case 5: bannerMessage = "Could not verify this profile. Check the server URL and model."
        default: bannerMessage = "Could not update the saved API key. Check Keychain access."
        }
        return false
    }

    func forgetProfileKey(_ endpoint: String) async {
        guard !isSwitching else { return }
        isSwitching = true
        defer { isSwitching = false }
        profileKey = ""
        if await updateProfileKey(url: endpoint, key: "") {
            bannerMessage = "Saved key removed. Restart active sessions to stop using it."
            await refreshStatus()
        }
    }

    func switchMode(to mode: String, customURL: String? = nil, presetName: String? = nil) async {
        guard !isSwitching else { return }
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/switch") else { return }
        if mode == "custom", (customURL ?? "").trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            bannerMessage = "Enter a custom server URL first."
            return
        }
        isSwitching = true
        bannerMessage = nil
        defer { isSwitching = false }

        if mode == "custom", let endpoint = customURL, endpoint == urlInput, endpoint.trimmingCharacters(in: .whitespacesAndNewlines) != "codex://local" {
            let key = profileKey.trimmingCharacters(in: .whitespacesAndNewlines)
            profileKey = ""
            if !key.isEmpty {
                guard await updateProfileKey(url: endpoint.trimmingCharacters(in: .whitespacesAndNewlines), key: key) else { return }
            }
        }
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
                    bannerMessage = "Click \"Authorize\" above to install the on-demand route watchdog and local root CA."
                }
            } else if customURL == "codex://local", (resp as? HTTPURLResponse)?.statusCode == 503 {
                bannerMessage = "Check the local Codex installation, ChatGPT sign-in and Guardian settings."
            } else if (resp as? HTTPURLResponse)?.statusCode == 401 {
                bannerMessage = "API key required. Enter the key for this profile and click Apply."
            } else if (resp as? HTTPURLResponse)?.statusCode == 403 {
                bannerMessage = "API key rejected. Enter a valid key for this profile."
            } else if (resp as? HTTPURLResponse)?.statusCode == 503 {
                bannerMessage = "Cannot access saved API key. Check Keychain access."
            } else if (resp as? HTTPURLResponse)?.statusCode == 409 {
                bannerMessage = "Custom mode requires a ready Route Watchdog. Check setup and try again."
            } else {
                bannerMessage = "Switch failed. Use an http:// or https:// server URL, or ws://127.0.0.1:PORT/p/MODEL/v1/realtime for local Realtime."
            }
        } catch {
            bannerMessage = "Cannot reach Bridge admin API: \(error.localizedDescription)"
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
                bannerMessage = "Bundled sky-bridge binary not found."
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
        env["SKY_BRIDGE_NATIVE_INTERACTION"] = (UserDefaults.standard.object(forKey: "NativeInteraction") as? Bool ?? true) ? "1" : "0"
        env["SKY_BRIDGE_EXECUTION_FEEDBACK"] = (UserDefaults.standard.object(forKey: "ExecutionFeedback") as? Bool ?? true) ? "1" : "0"
        env["SKY_BRIDGE_TELL_MODEL_TO_STOP"] = (UserDefaults.standard.object(forKey: "TellModelToStop") as? Bool ?? true) ? "1" : "0"
        if UserDefaults.standard.bool(forKey: "GuardianTouchID") {
            env["SKY_BRIDGE_GUARDIAN_TOUCH_ID"] = "1"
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
            self.bannerMessage = "Failed to start bundled Bridge daemon: \(error.localizedDescription)"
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
            bannerMessage = "Bundled route helper script sky_bridge_route.sh not found."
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
            bannerMessage = "Skydive.app not found (install Skydive via ChatGPT / Codex first)."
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
            for window in NSApplication.shared.windows where window.title.contains("Trajector") || window.identifier?.rawValue.contains("trajectories") == true || window.styleMask.contains(.titled) {
                window.makeKeyAndOrderFront(nil)
            }
        }
    }
}

// MARK: - Root Container Switching Onboarding & Main Control Panel

private struct AICheckPreferences: Decodable {
    let guardian: Bool
}

private struct AICheckUpdate: Encodable {
    let role = "guardian"
    let enabled: Bool
}

/// Saved preferences only. Nothing here reports or changes whether a check is running.
@MainActor
private final class AIChecksModel: ObservableObject {
    @Published private(set) var preferences: AICheckPreferences?
    @Published private(set) var isLoading = false
    @Published private(set) var isSaving = false

    private var loadGeneration = 0

    func load(adminBaseURL: String) async {
        // A save returns the full current state, so never race it with a read.
        guard !isSaving else { return }
        loadGeneration += 1
        let generation = loadGeneration
        isLoading = true
        preferences = nil
        let loaded = await Self.request(adminBaseURL: adminBaseURL)
        guard generation == loadGeneration else { return }
        preferences = loaded
        isLoading = false
    }

    func save(enabled: Bool, adminBaseURL: String) {
        guard !isLoading, !isSaving, let preferences,
              preferences.guardian != enabled else { return }
        isSaving = true
        Task {
            let saved = await Self.request(
                adminBaseURL: adminBaseURL,
                update: AICheckUpdate(enabled: enabled)
            )
            // After a failed save the stored value is unknown, so require a reload.
            self.preferences = saved?.guardian == enabled ? saved : nil
            isSaving = false
        }
    }

    private static func request(
        adminBaseURL: String,
        update: AICheckUpdate? = nil
    ) async -> AICheckPreferences? {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/ai-checks"),
              ["http", "https"].contains(url.scheme?.lowercased() ?? ""),
              ["127.0.0.1", "::1", "[::1]", "localhost"].contains(url.host?.lowercased() ?? "")
        else { return nil }
        var req = URLRequest(url: url)
        req.cachePolicy = .reloadIgnoringLocalCacheData
        req.timeoutInterval = 3.0
        do {
            if let update {
                req.httpMethod = "POST"
                req.setValue("application/json", forHTTPHeaderField: "Content-Type")
                req.httpBody = try JSONEncoder().encode(update)
            }
            let (data, resp) = try await URLSession.shared.data(for: req)
            guard let http = resp as? HTTPURLResponse, http.statusCode == 200 else { return nil }
            return try JSONDecoder().decode(AICheckPreferences.self, from: data)
        } catch {
            return nil
        }
    }
}

/// Keeps local control requests from being forwarded to another destination.
private final class RejectRedirects: NSObject, URLSessionTaskDelegate {
    func urlSession(
        _ session: URLSession, task: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping @Sendable (URLRequest?) -> Void
    ) {
        completionHandler(nil)
    }
}

private struct CodexModelOption: Decodable, Identifiable {
    let id: String
    let name: String
    let is_default: Bool
    let efforts: [String]
    let default_effort: String?
    let fast: Bool
}

private struct CodexModelControls: Codable {
    var effort: String?
    var fast: Bool
}

private struct CodexModelSettings: Decodable {
    let model: String?
    let per_model: [String: CodexModelControls]
}

private struct CodexModelsResponse: Decodable {
    /// Only a listing reports models. A confirmed change reports settings alone.
    let models: [CodexModelOption]?
    let settings: CodexModelSettings?
    let error: String?
}

private struct CodexModelUpdate: Encodable {
    let model: String?
    let controls: CodexModelControls?
}

/// Shows the models and settings the bridge reports. A change counts only once it is saved.
@MainActor
private final class CodexModelsModel: ObservableObject {
    @Published private(set) var models: [CodexModelOption] = []
    @Published private(set) var settings: CodexModelSettings?
    @Published private(set) var isBusy = false
    @Published private(set) var failure: String?
    /// Only a successful listing clears this, so saving a choice keeps Retry available.
    @Published private(set) var listFailure: String?

    /// The chosen model, or the reported default when none is chosen.
    var selected: CodexModelOption? {
        guard let settings else { return nil }
        guard let model = settings.model else { return models.first { $0.is_default } }
        return models.first { $0.id == model }
    }

    var controls: CodexModelControls {
        guard let model = settings?.model else {
            return CodexModelControls(effort: "low", fast: false)
        }
        return settings?.per_model[model] ?? CodexModelControls(effort: nil, fast: false)
    }

    func refresh(adminBaseURL: String) async {
        guard !isBusy else { return }
        isBusy = true
        defer { isBusy = false }
        apply(await Self.request(adminBaseURL: adminBaseURL), fallback: "Could not load models.")
        listFailure = failure
    }

    /// Pass no controls to restore what was last chosen for the model.
    func choose(_ model: String?, controls: CodexModelControls? = nil, adminBaseURL: String) {
        guard !isBusy else { return }
        isBusy = true
        Task {
            let update = CodexModelUpdate(model: model, controls: controls)
            let response = await Self.request(adminBaseURL: adminBaseURL, update: update)
            apply(response, fallback: "Model change not confirmed.")
            isBusy = false
        }
    }

    private func apply(_ response: CodexModelsResponse?, fallback: String) {
        guard let response else {
            failure = fallback
            return
        }
        failure = response.error
        if let listed = response.models, response.error == nil { models = listed }
        if let saved = response.settings { settings = saved }
    }

    private static func request(
        adminBaseURL: String,
        update: CodexModelUpdate? = nil
    ) async -> CodexModelsResponse? {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/codex-models"),
              ["http", "https"].contains(url.scheme?.lowercased() ?? ""),
              ["127.0.0.1", "::1", "[::1]", "localhost"].contains(url.host?.lowercased() ?? "")
        else { return nil }
        var req = URLRequest(url: url)
        req.cachePolicy = .reloadIgnoringLocalCacheData
        // Listing starts the local app server, which can take several seconds.
        req.timeoutInterval = 15
        do {
            if let update {
                req.httpMethod = "POST"
                req.setValue("application/json", forHTTPHeaderField: "Content-Type")
                req.httpBody = try JSONEncoder().encode(update)
            }
            let (data, resp) = try await URLSession.shared.data(for: req, delegate: RejectRedirects())
            guard let http = resp as? HTTPURLResponse, http.url == url else { return nil }
            // A refusal carries a fixed message in the same shape.
            return try JSONDecoder().decode(CodexModelsResponse.self, from: data)
        } catch {
            return nil
        }
    }
}

/// Model, effort and fast mode for the native backend.
private struct CodexModelRow: View {
    let adminBaseURL: String
    @StateObject private var codex = CodexModelsModel()

    private var fastHelp: String {
        guard let selected = codex.selected else { return "Fast mode needs an available model" }
        guard selected.fast else { return "This model has no fast mode" }
        return codex.controls.fast ? "Fast mode is on" : "Fast mode is off"
    }

    var body: some View {
        let selected = codex.selected
        let controls = codex.controls
        let model = codex.settings?.model
        let isFast = selected != nil && controls.fast

        VStack(alignment: .leading, spacing: 4) {
            // Model names can fill the panel, so effort and fast mode get their own line.
            VStack(alignment: .leading, spacing: 4) {
                Picker("Model", selection: Binding(
                    get: { model ?? "" },
                    set: { codex.choose($0.isEmpty ? nil : $0, adminBaseURL: adminBaseURL) }
                )) {
                    Text("Default · GPT-6-Luna · Low").tag("")
                    ForEach(codex.models) { option in
                        Text(option.name).tag(option.id)
                    }
                    if let model, selected == nil {
                        Text(codex.models.isEmpty ? model : "\(model) (unavailable)").tag(model)
                    }
                }
                .help("Models available to your ChatGPT sign-in")

                HStack(spacing: 6) {
                    if let selected, !selected.efforts.isEmpty {
                        Picker("Effort", selection: Binding(
                            get: { controls.effort ?? "" },
                            set: { effort in
                                // Picking the current value again must not select the default model.
                                guard effort != controls.effort ?? "" else { return }
                                codex.choose(
                                    selected.id,
                                    controls: CodexModelControls(effort: effort.isEmpty ? nil : effort, fast: isFast),
                                    adminBaseURL: adminBaseURL
                                )
                            }
                        )) {
                            Text(selected.default_effort.map { "Default (\($0))" } ?? "Default effort").tag("")
                            ForEach(selected.efforts, id: \.self) { Text($0.capitalized).tag($0) }
                        }
                        .fixedSize()
                        .help("Reasoning effort for this model. Higher effort can delay spoken requests.")
                    }

                    Button {
                        guard let selected else { return }
                        codex.choose(
                            selected.id,
                            controls: CodexModelControls(effort: controls.effort, fast: !isFast),
                            adminBaseURL: adminBaseURL
                        )
                    } label: {
                        Image(systemName: isFast ? "bolt.fill" : "bolt")
                            .foregroundStyle(isFast ? Color.yellow : Color.secondary)
                    }
                    .buttonStyle(.plain)
                    .disabled(selected?.fast != true)
                    .help(fastHelp)
                    .accessibilityLabel("Fast mode")
                    .accessibilityValue(isFast ? "On" : "Off")

                    if codex.isBusy { ProgressView().controlSize(.mini) }
                }
            }
            .labelsHidden()
            .pickerStyle(.menu)
            .controlSize(.small)
            .disabled(codex.isBusy)

            if model == nil, selected == nil, !codex.models.isEmpty {
                Text("Luna on Low is unavailable. Choose another model.")
                    .font(.caption2).foregroundStyle(.orange)
            }
            if let failure = codex.failure ?? codex.listFailure {
                HStack(spacing: 6) {
                    Text(failure).font(.caption2).foregroundStyle(.orange)
                        .fixedSize(horizontal: false, vertical: true)
                    Button("Retry") { Task { await codex.refresh(adminBaseURL: adminBaseURL) } }
                        .controlSize(.mini)
                        .disabled(codex.isBusy)
                }
            }
        }
        .task { await codex.refresh(adminBaseURL: adminBaseURL) }
    }
}

private struct ChannelCaptureStatus: Decodable {
    let available: Bool
    let recording: Bool
    let files: Int
    let incomplete: Bool
}

private struct ChannelCaptureUpdate: Encodable {
    let recording: Bool
}

/// Shows what the bridge reports. A change counts only once the bridge confirms it.
@MainActor
private final class ChannelCaptureModel: ObservableObject {
    @Published private(set) var status: ChannelCaptureStatus?
    @Published private(set) var isChanging = false
    /// The recording state last asked for, while the bridge has not confirmed it.
    @Published private var unconfirmed: Bool?

    var failure: String? {
        guard let unconfirmed else { return nil }
        return unconfirmed
            ? "Start not confirmed."
            : "Stop not confirmed. Recording may still be on."
    }

    private var generation = 0

    func refresh(adminBaseURL: String) async {
        guard !isChanging else { return }
        generation += 1
        let current = generation
        let loaded = await Self.request(adminBaseURL: adminBaseURL)
        // A change made meanwhile has the newer answer.
        guard current == generation, !Task.isCancelled else { return }
        status = loaded
        // Only a report that matches the request settles it.
        if let loaded, loaded.recording == unconfirmed { unconfirmed = nil }
    }

    func set(recording: Bool, adminBaseURL: String) {
        guard !isChanging else { return }
        isChanging = true
        unconfirmed = nil
        generation += 1
        Task {
            let confirmed = await Self.request(
                adminBaseURL: adminBaseURL,
                update: ChannelCaptureUpdate(recording: recording)
            )
            status = confirmed
            if confirmed?.recording != recording { unconfirmed = recording }
            isChanging = false
        }
    }

    private static func request(
        adminBaseURL: String,
        update: ChannelCaptureUpdate? = nil
    ) async -> ChannelCaptureStatus? {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/channel-capture"),
              ["http", "https"].contains(url.scheme?.lowercased() ?? ""),
              ["127.0.0.1", "::1", "[::1]", "localhost"].contains(url.host?.lowercased() ?? "")
        else { return nil }
        var req = URLRequest(url: url)
        req.cachePolicy = .reloadIgnoringLocalCacheData
        req.timeoutInterval = 2
        do {
            if let update {
                req.httpMethod = "POST"
                req.setValue("application/json", forHTTPHeaderField: "Content-Type")
                req.httpBody = try JSONEncoder().encode(update)
            }
            let (data, resp) = try await URLSession.shared.data(for: req, delegate: RejectRedirects())
            guard let http = resp as? HTTPURLResponse, http.statusCode == 200 else { return nil }
            return try JSONDecoder().decode(ChannelCaptureStatus.self, from: data)
        } catch {
            return nil
        }
    }
}

private struct BridgeSettingsView: View {
    @ObservedObject var vm: BridgeViewModel
    @StateObject private var aiChecks = AIChecksModel()
    @StateObject private var channelCapture = ChannelCaptureModel()
    @AppStorage("DisableLocalSpeech") private var speechDisabled = false
    @AppStorage("GuardianTouchID") private var guardianTouchID = false
    @AppStorage("NativeInteraction") private var nativeInteraction = true
    @AppStorage("ExecutionFeedback") private var executionFeedback = true
    @AppStorage("TellModelToStop") private var tellModelToStop = true
    @State private var loginError: String?

    var body: some View {
        Form {
            Section("General") {
                Toggle("Launch at login", isOn: Binding(
                    get: { vm.loginItemEnabled },
                    set: { enabled in
                        if enabled != BridgeViewModel.queryLoginItemEnabled() {
                            vm.toggleLoginItem()
                            loginError = vm.bannerMessage
                        } else {
                            vm.loginItemEnabled = enabled
                            loginError = nil
                        }
                    }
                ))
                if let loginError {
                    Text(loginError).foregroundStyle(.red).font(.callout)
                } else if SMAppService.mainApp.status == .requiresApproval {
                    Text("Approve SkyBridge in System Settings → General → Login Items.")
                        .font(.callout)
                }
            }
            Section {
                Toggle("On-device voice input", isOn: Binding(
                    get: { !speechDisabled },
                    set: { speechDisabled = !$0 }
                ))
            } header: {
                Text("Saved model profiles")
            } footer: {
                Text("Restart SkyBridge to apply voice changes. On macOS 26 or later, the bundled speech helper transcribes English locally. The selected model receives the text. Profile restrictions still apply.")
                    .fixedSize(horizontal: false, vertical: true)
            }
            Section {
                Toggle("Execution Feedback", isOn: $executionFeedback)
                Toggle("Native Interaction", isOn: $nativeInteraction)
                Toggle("Tell model to stop", isOn: $tellModelToStop)
                    .disabled(nativeInteraction)
            } header: {
                Text("Model interaction")
            } footer: {
                Text("Restart SkyBridge to apply changes to saved model profiles. Feedback sends action results automatically. The model can still request results when it’s off. Native Interaction limits bridge tools to the screen, keyboard and pointer. Turn it off to allow supported provider tools under existing permissions. Remote servers control their own tools. With Native Interaction off, speech uses final transcripts. Tell model to stop sends “stop” to an active local provider turn. Standard HTTP streams cannot be steered and are cancelled.")
                    .fixedSize(horizontal: false, vertical: true)
            }
            Section {
                if vm.bridgeOnline, let status = vm.status {
                    switch status.guardian_profile {
                    case "configured":
                        Text("Guardian configured for this model profile.")
                    case "off":
                        Text("Guardian is off for this model profile.")
                    case "invalid":
                        Text("Guardian settings don’t match this profile. New sessions are blocked.")
                            .foregroundStyle(.red)
                    default:
                        Text("Guardian status unavailable for this connection.")
                    }
                }
                Toggle("Guardian preference", isOn: Binding(
                    get: { aiChecks.preferences?.guardian ?? false },
                    set: { aiChecks.save(enabled: $0, adminBaseURL: vm.adminBaseURL) }
                ))
                .disabled(aiChecks.preferences == nil || aiChecks.isLoading || aiChecks.isSaving)
                if aiChecks.isSaving {
                    Text("Saving…").font(.callout).foregroundStyle(.secondary)
                } else if aiChecks.isLoading {
                    Text("Loading…").font(.callout).foregroundStyle(.secondary)
                } else if aiChecks.preferences == nil {
                    HStack {
                        Text("AI check preferences unavailable.").font(.callout)
                        Spacer()
                        Button("Retry") {
                            Task { await aiChecks.load(adminBaseURL: vm.adminBaseURL) }
                        }
                    }
                }
                Toggle("Ask me when Guardian is unsure", isOn: $guardianTouchID)
            } header: {
                Text("AI Checks")
            } footer: {
                Text("Guardian preference is saved only. It does not turn on review or change your active profile. When Guardian is configured and unsure, SkyBridge can show the exact actions and wait up to 10 seconds for Touch ID. Without it, they are denied. Restart SkyBridge to apply this choice.")
                    .fixedSize(horizontal: false, vertical: true)
            }
            Section {
                HStack {
                    if let capture = channelCapture.status {
                        if !capture.available {
                            Text("Off. No recording folder was set at launch.")
                        } else if capture.recording {
                            Text("Recording. Session files: \(capture.files)")
                        } else {
                            Text("Stopped. Session files: \(capture.files)")
                        }
                    } else {
                        Text("Recording status unavailable.")
                    }
                    Spacer()
                    // Stop stays available while the status is unknown.
                    if let capture = channelCapture.status, !capture.recording {
                        Button("Start") {
                            channelCapture.set(recording: true, adminBaseURL: vm.adminBaseURL)
                        }
                        .disabled(!capture.available || channelCapture.isChanging)
                    } else {
                        Button("Stop") {
                            channelCapture.set(recording: false, adminBaseURL: vm.adminBaseURL)
                        }
                        .disabled(channelCapture.isChanging)
                    }
                }
                if channelCapture.status?.incomplete == true {
                    Text("Some sessions were not fully recorded. Check the bridge log.")
                        .font(.callout)
                }
                if let failure = channelCapture.failure {
                    Text(failure).foregroundStyle(.red).font(.callout)
                }
            } header: {
                Text("Channel inspection")
            } footer: {
                Text("Records event types, sizes and times on this Mac, not message content. Only model profile sessions run by this bridge are covered, not external servers. Start applies to new sessions. Stop ends recording for open sessions, and they do not resume. To allow recording, launch the bridge with SKY_BRIDGE_CHANNEL_METADATA_DIR set to a private folder. While it is set, recording is on each time the bridge starts.")
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
        .formStyle(.grouped)
        .frame(width: 440, height: 580)
        .onAppear {
            vm.loginItemEnabled = BridgeViewModel.queryLoginItemEnabled()
            NSApp.activate(ignoringOtherApps: true)
        }
        // Loads on open, and again whenever the bridge goes offline or returns.
        .task(id: vm.bridgeOnline) {
            await aiChecks.load(adminBaseURL: vm.adminBaseURL)
        }
        // Recording can fail or restart with the bridge while this window is open.
        .task(id: vm.bridgeOnline) {
            while !Task.isCancelled {
                await channelCapture.refresh(adminBaseURL: vm.adminBaseURL)
                try? await Task.sleep(nanoseconds: 2_000_000_000)
            }
        }
    }


}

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
    @State private var forgetEndpoint: String?
    @ObservedObject var vm: BridgeViewModel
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

            if !vm.bridgeOnline || vm.status?.profile_stopped != nil {
                if vm.bridgeOnline && vm.status?.profile_stopped == true {
                    Label("Model sessions blocked until the bridge daemon restarts.", systemImage: "stop.circle.fill")
                        .font(.caption)
                        .foregroundStyle(.red)
                } else {
                    Button(role: .destructive) {
                        Task { await vm.stopProfiles() }
                    } label: {
                        Label("Stop All Bridge Model Sessions", systemImage: "stop.circle.fill")
                    }
                    .help("Disconnect managed sessions and block new ones until the bridge daemon restarts. Does not stop passthrough servers.")
                }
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
                Text("Bundled daemon not running")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }

            Spacer()

            HStack(spacing: 5) {
                Circle()
                    .fill(Color.secondary)
                    .frame(width: 6.5, height: 6.5)
                Text("Offline")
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
            if st.profile_stopped == true { return "Model Sessions Blocked" }
            if !isCustomOn { return "Official OpenAI Direct" }
            if !st.customRouteReady { return "Routing inactive" }
            if st.keyError != nil { return "Authentication needed" }
            return st.upstream_scheme == "codex" ? "Codex Active" : "Custom Server Active"
        }()
        let pillText: String = {
            if st.profile_stopped == true { return "Stopped" }
            if !isCustomOn { return "OFF" }
            if vm.needsFirstTimeBootstrap(st) { return "Setup" }
            if !st.customRouteReady {
                return st.route_error == nil
                    ? "Pending"
                    : "Failed"
            }
            if st.upstream_healthy {
                return st.upstream_rtt_ms.map { String(format: "%.1f ms", $0) } ?? "ON"
            }
            return st.unhealthyLabel
        }()
        let pillColor: Color = {
            if st.profile_stopped == true { return .red }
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
                      ? "Turn off custom routing and return to official OpenAI"
                      : "Turn on routing to your custom Agent Server")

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
                            ? "chatgpt.com:443 (L4 Passthrough)"
                            : "chatgpt.com:443 (Direct · No hosts)"))
                        .font(.caption.monospaced())
                        .foregroundStyle(.secondary)
                        .lineLimit(1)
                        .truncationMode(.middle)

                    Text(isCustomOn
                         ? "Click to return to Official OpenAI"
                         : "Click to route to Custom Server")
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
                return "Route Watchdog update required"
            }
            let missingCert = (st.cert_trusted == false)
            let missingWatchdog = !(st.route_watchdog_ready ?? st.system_route_installed)
            if missingCert && missingWatchdog {
                return "Local CA & Route authorization missing"
            } else if missingCert {
                return "Local TLS Root CA is not trusted"
            } else {
                return "On-demand Route Watchdog not installed"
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
                    Text(upgrade ? "Update" : "Authorize")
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
            .help("Open Setup Checklist / Onboarding…")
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
                Label("Local Bridge API (127.0.0.1:8766) Offline", systemImage: "bolt.slash")
                    .font(.subheadline.weight(.medium))
                Text("You can still inspect archived trajectories locally, or launch the bundled Bridge daemon now.")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Button {
                    vm.launchLocalBridgeDaemon()
                } label: {
                    Text("Start Bundled Bridge Daemon")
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
                    Text("Backend model")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Spacer()
                    if isCustomOn {
                        HStack(spacing: 4) {
                            Circle()
                                .fill(st.upstream_healthy ? Color.green : Color.orange)
                                .frame(width: 6, height: 6)
                            Text(st.upstream_healthy
                                 ? "Server reachable"
                                 : st.unhealthyLabel)
                                .font(.caption2.monospacedDigit())
                                .foregroundStyle(st.upstream_healthy ? .green : .orange)
                        }
                    } else {
                        Text("Standby")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }

                HStack(spacing: 8) {
                    VStack(alignment: .leading, spacing: 2) {
                        Text("Codex · Local app-server").font(.caption.weight(.medium))
                        Text("ChatGPT login · Warm threads · Native interruption")
                            .font(.caption2).foregroundStyle(.secondary)
                    }
                    Spacer()
                    Button(isCustomOn && st.upstream_scheme == "codex" ? "Selected" : "Use Codex") {
                        Task { await vm.switchMode(to: "custom", customURL: "codex://local", presetName: "Codex") }
                    }
                    .controlSize(.small)
                    .disabled(vm.isSwitching || (isCustomOn && st.upstream_scheme == "codex"))
                    .help("Uses your signed-in Codex model for speech and shared screen input, without a relay.")
                }
                if isCustomOn && st.usageLimited {
                    Text("Your limits have been reached. Switch models in SkyBridge Settings or wait for the limit to reset.")
                        .font(.caption)
                        .foregroundStyle(.orange)
                        .fixedSize(horizontal: false, vertical: true)
                }
                if isCustomOn && st.upstream_scheme == "codex" {
                    CodexModelRow(adminBaseURL: vm.adminBaseURL)
                }

                HStack(spacing: 6) {
                    TextField("http(s)://HOST or ws://127.0.0.1:PORT/p/MODEL/v1/realtime", text: $vm.urlInput)
                        .disabled(vm.isSwitching)
                        .textFieldStyle(.roundedBorder)
                        .font(.caption.monospaced())
                        .onSubmit {
                            Task { await vm.switchMode(to: "custom", customURL: vm.urlInput, presetName: vm.presetNameInput) }
                        }

                    Button("Apply") {
                        Task { await vm.switchMode(to: "custom", customURL: vm.urlInput, presetName: vm.presetNameInput) }
                    }
                    .buttonStyle(.borderedProminent)
                    .controlSize(.small)
                    .disabled(vm.isSwitching)
                }

                HStack(spacing: 6) {
                    SecureField("API key (optional)", text: $vm.profileKey)
                        .textFieldStyle(.roundedBorder)
                        .help("Leave blank to keep the saved key. Keys are stored in Keychain for this profile only.")
                        .onSubmit {
                            Task { await vm.switchMode(to: "custom", customURL: vm.urlInput, presetName: vm.presetNameInput) }
                        }
                        .onDisappear { vm.profileKey = "" }
                    Button("Forget Key") {
                        forgetEndpoint = vm.urlInput.trimmingCharacters(in: .whitespacesAndNewlines)
                    }
                    .controlSize(.small)
                    .disabled(vm.urlInput.isEmpty)
                    .confirmationDialog("Forget the saved key for this profile?", isPresented: Binding(
                        get: { forgetEndpoint != nil }, set: { if !$0 { forgetEndpoint = nil } }
                    ), presenting: forgetEndpoint) { endpoint in
                        Button("Forget Key", role: .destructive) {
                            Task { await vm.forgetProfileKey(endpoint) }
                        }
                    } message: { endpoint in Text(endpoint) }
                }
                .disabled(vm.isSwitching)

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
                                    .help("Remove this preset")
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
                        Text("Trajectory Inspector")
                            .font(.subheadline.weight(.medium))
                            .foregroundStyle(.primary)
                        Text(verbatim: "\(vm.displayedTrajectoryCount) archived sessions · Frame & request replay")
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
                        if !watchdogReady { return ("Setup needed", .orange) }
                        if st.cert_trusted == false { return ("CA untrusted", .orange) }
                        if st.mode == "custom" {
                            return st.system_route_installed
                                ? ("Routing active", .secondary)
                                : ("Waiting route", .orange)
                        }
                        return st.system_route_installed
                            ? ("Route ready", .secondary)
                            : ("Watchdog ready", .secondary)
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
                Label("Open Skydive", systemImage: "arrow.up.forward.app")
                    .font(.caption2.weight(.medium))
            }
            .buttonStyle(.bordered)
            .controlSize(.mini)
            .help("Launch or focus Skydive.app")

            Menu {
                Button {
                    Task { await vm.openSkydiveApp() }
                } label: {
                    Label("Open Skydive.app", systemImage: "arrow.up.forward.app")
                }

                Button {
                    openWindow(id: "trajectories")
                    vm.focusTrajectoryWindow()
                } label: {
                    Label("Open Trajectory Inspector…", systemImage: "clock.arrow.circlepath")
                }

                Button {
                    vm.openTraceFolder()
                } label: {
                    Label("Reveal Trajectories in Finder", systemImage: "folder")
                }

                Button {
                    vm.openBridgeLog()
                } label: {
                    Label("View Bridge Logs", systemImage: "doc.text")
                }

                Divider()

                SettingsLink {
                    Label("Settings…", systemImage: "gearshape")
                }
                .keyboardShortcut(",", modifiers: .command)

                Button {
                    vm.toggleLoginItem()
                } label: {
                    Label(
                        vm.loginItemEnabled
                            ? "Disable Launch at Login"
                            : "Enable Launch at Login",
                        systemImage: vm.loginItemEnabled ? "checkmark.circle.fill" : "sunrise"
                    )
                }

                Button {
                    withAnimation(.easeInOut(duration: 0.2)) {
                        vm.reopenOnboarding()
                    }
                } label: {
                    Label("Setup Checklist / Onboarding…", systemImage: "checklist")
                }

                Button {
                    vm.runPrivilegedRouteScript(action: "bootstrap")
                } label: {
                    Label("One-Click Setup (CA & Route)…", systemImage: "wand.and.stars")
                }

                if (vm.status?.boot_route_daemon_installed == true) || (vm.status?.system_route_installed == true) || (vm.status?.route_watchdog_ready == true) {
                    Button {
                        vm.runPrivilegedRouteScript(action: "off")
                    } label: {
                        Label("Disable Route & Watchdog…", systemImage: "network.slash")
                    }
                }

                Button(role: .destructive) {
                    vm.runPrivilegedRouteScript(action: "uninstall")
                } label: {
                    Label("Full Uninstall (Remove Local CA)…", systemImage: "trash")
                }

                Divider()

                Button(role: .destructive) {
                    vm.stopOwnedBridgeDaemon()
                    NSApplication.shared.terminate(nil)
                } label: {
                    Label("Quit SkyBridge", systemImage: "power")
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

        Settings {
            BridgeSettingsView(vm: viewModel)
        }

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
