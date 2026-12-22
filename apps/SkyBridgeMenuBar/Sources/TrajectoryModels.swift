import AppKit
import AVFoundation
import CoreMedia
import Foundation
import SwiftUI

// MARK: - Trajectory Summary & Detail Data Models

struct TrajectorySummaryItem: Identifiable, Hashable {
    var id: String { folderName }
    let folderName: String
    let folderURL: URL
    let sessionID: String
    let startedUnixMs: UInt64
    let endedUnixMs: UInt64
    let durationMs: UInt64
    let headline: String
    let status: SessionOutcomeStatus
    let cuaTurnCount: Int
    let utteranceCount: Int
    let toolCallCount: Int
    let avgTtftMs: Double?
    let totalBytes: UInt64
    let source: String
    let agentName: String
    let omniModel: String
    let cuaModel: String
    let hasCuaVideo: Bool
    let hasOmniVideo: Bool
    let hasMicAudio: Bool
    let hasTtsAudio: Bool
    let cuaVideoFile: String?
    let voiceVideoFile: String?
    let micAudioFile: String?
    let ttsAudioFile: String?

    var isRemote: Bool {
        source == "remote_agent"
    }

    var sourceBadgeLabel: String? {
        switch source {
        case "remote_agent": return L("Remote", "远端")
        default: return nil
        }
    }

    var startedDate: Date {
        Date(timeIntervalSince1970: TimeInterval(startedUnixMs) / 1000.0)
    }

    var isConnectOnly: Bool {
        status == .connectOnly
    }

    var formattedDuration: String {
        if durationMs == 0 { return "—" }
        let sec = Double(durationMs) / 1000.0
        if sec < 60 {
            return String(format: "%.1fs", sec)
        }
        let m = Int(sec) / 60
        let s = Int(sec) % 60
        return String(format: "%dm %02ds", m, s)
    }

    var formattedBytes: String {
        ByteCountFormatter.string(fromByteCount: Int64(totalBytes), countStyle: .file)
    }
}

enum SessionOutcomeStatus: String, Hashable {
    case completed
    case interrupted
    case error
    case connectOnly = "connect_only"

    var label: String {
        switch self {
        case .completed: return L("Completed", "已完成")
        case .interrupted: return L("Preempted", "已抢占/中断")
        case .error: return L("Error", "执行异常")
        case .connectOnly: return L("Probe Only", "预检建连")
        }
    }

    var symbolName: String {
        switch self {
        case .completed: return "checkmark.circle.fill"
        case .interrupted: return "bolt.horizontal.circle.fill"
        case .error: return "exclamationmark.circle.fill"
        case .connectOnly: return "circle.dotted"
        }
    }

    var tintColor: Color {
        switch self {
        case .completed: return .green
        case .interrupted: return .orange
        case .error: return .red
        case .connectOnly: return .secondary
        }
    }
}

struct CuaTurnTelemetryItem: Hashable {
    let ttftMs: Double
    let firstLineMs: Double
    let totalMs: Double
    let promptTokens: Int
    let cachedTokens: Int
    let imageTokens: Int
    let completionTokens: Int
    let chunkCount: Int

    var cacheHitRatio: Double {
        guard promptTokens > 0 else { return 0 }
        return min(1.0, Double(cachedTokens) / Double(promptTokens))
    }
}

struct PromptMessagePreview: Identifiable, Hashable {
    let id = UUID()
    let role: String
    let textSummary: String
    let imageRefs: [String]
}

struct CuaTurnRecordItem: Identifiable, Hashable {
    var id: Int { index }
    let index: Int          // 0-based position in session
    let turnNumber: Int     // 1-based turn_index from JSONL
    let taskID: UInt64
    let unixMs: UInt64
    let subgoal: String
    let isVerification: Bool
    let frameIndex: Int
    let videoTimeSec: Double
    let frameWidth: Int
    let frameHeight: Int
    let captureNtpMs: Int64?
    let videoRef: String
    let status: String
    let rawContent: String
    let telemetry: CuaTurnTelemetryItem?
    let executionOutcome: String
    let peerErrors: [String]
    let parsedActions: [ParsedOgCommand]
    let spatialMarkers: [SpatialActionMarker]
    let spatialPaths: [SpatialActionPath]
    let keystrokeBadges: [String]
    let promptMessages: [PromptMessagePreview]
    let rawRequestPrettyJSON: String

    var hasIssue: Bool {
        !peerErrors.isEmpty || status.hasPrefix("error")
    }

    /// The request failed and was tried again, so nothing ran.
    var isRetried: Bool {
        status.hasPrefix("retried")
    }

    var isPreempted: Bool {
        executionOutcome.contains("interrupt") || executionOutcome.contains("preempt")
    }
}

enum OmniEventKind: String, Hashable {
    case userSpeech
    case userText
    case toolCall
    case taskUpdate
    case assistantSpeech
    case assistantText
    case error

    var symbolName: String {
        switch self {
        case .userSpeech: return "mic.fill"
        case .userText: return "keyboard.fill"
        case .toolCall: return "arrow.triangle.branch"
        case .taskUpdate: return "checkmark.rectangle.stack.fill"
        case .assistantSpeech: return "waveform"
        case .assistantText: return "text.bubble.fill"
        case .error: return "exclamationmark.triangle.fill"
        }
    }

    var tintColor: Color {
        switch self {
        case .userSpeech, .userText: return .blue
        case .toolCall: return .indigo
        case .taskUpdate: return .teal
        case .assistantSpeech, .assistantText: return .green
        case .error: return .red
        }
    }
}

struct OmniTimelineEventItem: Identifiable, Hashable {
    let id: Int
    let unixMs: UInt64
    let direction: String
    let kind: OmniEventKind
    let title: String
    let detail: String
    let rawPrettyJSON: String
}

enum UnifiedTimelineEntry: Identifiable, Hashable {
    case omni(OmniTimelineEventItem)
    case cua(CuaTurnRecordItem)

    var id: String {
        switch self {
        case .omni(let e): return "omni_\(e.id)"
        case .cua(let c): return "cua_\(c.index)"
        }
    }

    var unixMs: UInt64 {
        switch self {
        case .omni(let e): return e.unixMs
        case .cua(let c): return c.unixMs
        }
    }
}

struct LoadedTrajectoryDetail {
    let summary: TrajectorySummaryItem
    let contextText: String
    let reasoningEffort: String
    let enabledHotkeys: [String]
    let cuaTurns: [CuaTurnRecordItem]
    let omniEvents: [OmniTimelineEventItem]
    let unifiedTimeline: [UnifiedTimelineEntry]
}

// MARK: - SkyBridge `og` DSL Parser & Coordinate Overlay Extractor

struct ParsedOgCommand: Identifiable, Hashable {
    let id = UUID()
    let lineNumber: Int
    let rawLine: String
    let verb: String
    let summary: String
    let symbolName: String
}

enum SpatialMarkerStyle: Hashable {
    case leftClick
    case rightClick
    case doubleClick
    case moveOnly
    case scroll(dx: Int, dy: Int)
    case note

    var color: Color {
        switch self {
        case .leftClick: return .accentColor
        case .rightClick: return .orange
        case .doubleClick: return .purple
        case .moveOnly: return .cyan
        case .scroll: return .mint
        case .note: return .yellow
        }
    }

    var badgeText: String {
        switch self {
        case .leftClick: return L("Click", "单击")
        case .rightClick: return L("Right Click", "右击")
        case .doubleClick: return L("Double Click", "双击")
        case .moveOnly: return L("Move", "移动")
        case .scroll(_, let dy): return dy < 0 ? L("Scroll Down", "下滑") : L("Scroll Up", "上滑")
        case .note: return L("Note", "便签")
        }
    }
}

struct SpatialActionMarker: Identifiable, Hashable {
    let id = UUID()
    let stepOrder: Int
    let x: Double
    let y: Double
    let style: SpatialMarkerStyle
    let label: String
}

struct SpatialActionPath: Identifiable, Hashable {
    let id = UUID()
    let fromX: Double
    let fromY: Double
    let toX: Double
    let toY: Double
    let isInk: Bool
}

enum OgActionParser {
    static func parse(rawContent: String) -> (
        commands: [ParsedOgCommand],
        markers: [SpatialActionMarker],
        paths: [SpatialActionPath],
        keystrokes: [String]
    ) {
        var commands: [ParsedOgCommand] = []
        var markers: [SpatialActionMarker] = []
        var paths: [SpatialActionPath] = []
        var keystrokes: [String] = []

        var cursorX: Double?
        var cursorY: Double?
        var cursorConsumed = false
        var draggingFrom: (Double, Double)?
        var stepCounter = 1

        let lines = rawContent.split(whereSeparator: \.isNewline).map {
            String($0).trimmingCharacters(in: .whitespaces)
        }.filter { !$0.isEmpty }

        for (idx, line) in lines.enumerated() {
            let ln = idx + 1
            if line.hasPrefix("move") {
                let rest = line.dropFirst(4).trimmingCharacters(in: .whitespaces)
                if let (px, py, isRel) = parseXYPair(String(rest)) {
                    // Flush previous unconsumed move as moveOnly marker
                    if let cx = cursorX, let cy = cursorY, !cursorConsumed, draggingFrom == nil {
                        markers.append(SpatialActionMarker(
                            stepOrder: stepCounter,
                            x: cx,
                            y: cy,
                            style: .moveOnly,
                            label: "(\(Int(cx)), \(Int(cy)))"
                        ))
                        stepCounter += 1
                    }
                    let nx = isRel ? ((cursorX ?? 0) + px) : px
                    let ny = isRel ? ((cursorY ?? 0) + py) : py
                    if let (dx0, dy0) = draggingFrom {
                        paths.append(SpatialActionPath(fromX: dx0, fromY: dy0, toX: nx, toY: ny, isInk: false))
                        draggingFrom = (nx, ny)
                    }
                    cursorX = nx
                    cursorY = ny
                    cursorConsumed = false
                    commands.append(ParsedOgCommand(
                        lineNumber: ln,
                        rawLine: line,
                        verb: "move",
                        summary: L("Move cursor to (\(Int(nx)), \(Int(ny)))", "移动光标至 (\(Int(nx)), \(Int(ny)))"),
                        symbolName: "cursorarrow.motionlines"
                    ))
                    continue
                }
            }

            if line.hasPrefix("click") {
                let btn = line.dropFirst(5).trimmingCharacters(in: .whitespaces)
                let style: SpatialMarkerStyle = (btn == "right") ? .rightClick : .leftClick
                if let cx = cursorX, let cy = cursorY {
                    markers.append(SpatialActionMarker(
                        stepOrder: stepCounter,
                        x: cx,
                        y: cy,
                        style: style,
                        label: "\(style.badgeText) (\(Int(cx)), \(Int(cy)))"
                    ))
                    stepCounter += 1
                    cursorConsumed = true
                }
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "click",
                    summary: btn == "right" ? L("Right click", "右键单击") : L("Left click", "左键单击"),
                    symbolName: "cursorarrow.click"
                ))
                continue
            }

            if line == "double_click" {
                if let cx = cursorX, let cy = cursorY {
                    markers.append(SpatialActionMarker(
                        stepOrder: stepCounter,
                        x: cx,
                        y: cy,
                        style: .doubleClick,
                        label: "\(L("Double Click", "双击")) (\(Int(cx)), \(Int(cy)))"
                    ))
                    stepCounter += 1
                    cursorConsumed = true
                }
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "double_click",
                    summary: L("Double click", "左键双击"),
                    symbolName: "cursorarrow.click.2"
                ))
                continue
            }

            if line.hasPrefix("drag ") {
                let arg = String(line.dropFirst(5)).trimmingCharacters(in: .whitespaces)
                let parts = arg.split(separator: " ")
                if parts.count == 2,
                   let (x1, y1, _) = parseXYPair(String(parts[0])),
                   let (x2, y2, _) = parseXYPair(String(parts[1])) {
                    paths.append(SpatialActionPath(fromX: x1, fromY: y1, toX: x2, toY: y2, isInk: false))
                    markers.append(SpatialActionMarker(
                        stepOrder: stepCounter,
                        x: x2,
                        y: y2,
                        style: .leftClick,
                        label: "\(L("Drag End", "拖拽终点")) (\(Int(x2)), \(Int(y2)))"
                    ))
                    stepCounter += 1
                    cursorX = x2
                    cursorY = y2
                    cursorConsumed = true
                } else if let cx = cursorX, let cy = cursorY {
                    draggingFrom = (cx, cy)
                    cursorConsumed = true
                }
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "drag",
                    summary: L("Drag (\(arg))", "按住拖拽 (\(arg))"),
                    symbolName: "hand.draw"
                ))
                continue
            }

            if line == "release" {
                draggingFrom = nil
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "release",
                    summary: L("Release key / modifier", "释放按键/修饰键"),
                    symbolName: "hand.raised"
                ))
                continue
            }

            if line.hasPrefix("scroll ") {
                let arg = String(line.dropFirst(7)).trimmingCharacters(in: .whitespaces)
                let (dx, dy) = parseScrollDelta(arg)
                if let cx = cursorX, let cy = cursorY {
                    markers.append(SpatialActionMarker(
                        stepOrder: stepCounter,
                        x: cx,
                        y: cy,
                        style: .scroll(dx: dx, dy: dy),
                        label: "\(L("Scroll", "滚动")) (\(dx), \(dy))"
                    ))
                    stepCounter += 1
                    cursorConsumed = true
                }
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "scroll",
                    summary: L("Scroll wheel dx=\(dx), dy=\(dy)", "滚轮滚动 dx=\(dx), dy=\(dy)"),
                    symbolName: "arrow.up.and.down.circle"
                ))
                continue
            }

            if line.hasPrefix("text ") {
                let literal = String(line.dropFirst(5))
                keystrokes.append(L("Type \"\(literal)\"", "输入 “\(literal)”"))
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "text",
                    summary: L("Live-type \"\(literal)\"", "流式输入文本 “\(literal)”"),
                    symbolName: "character.cursor.ibeam"
                ))
                continue
            }

            if line.hasPrefix("press ") {
                let key = String(line.dropFirst(6)).trimmingCharacters(in: .whitespaces)
                keystrokes.append(L("Key \(key)", "按键 \(key)"))
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "press",
                    summary: L("Press key \(key)", "敲击按键 \(key)"),
                    symbolName: "keyboard"
                ))
                continue
            }

            if line.hasPrefix("hold ") {
                let key = String(line.dropFirst(5)).trimmingCharacters(in: .whitespaces)
                keystrokes.append(L("Hold \(key)", "按住 \(key)"))
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "hold",
                    summary: L("Hold modifier \(key)", "按住修饰键 \(key)"),
                    symbolName: "command"
                ))
                continue
            }

            if line.hasPrefix("hotkey ") {
                let hk = String(line.dropFirst(7)).trimmingCharacters(in: .whitespaces)
                keystrokes.append(L("Hotkey \(hk)", "系统热键 \(hk)"))
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "hotkey",
                    summary: L("Trigger symbolic hotkey \(hk)", "触发系统符号热键 \(hk)"),
                    symbolName: "command.square"
                ))
                continue
            }

            if line.hasPrefix("sleep ") {
                let ms = String(line.dropFirst(6)).trimmingCharacters(in: .whitespaces)
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "sleep",
                    summary: L("Wait \(ms) ms", "等待 \(ms) ms"),
                    symbolName: "timer"
                ))
                continue
            }

            if line.hasPrefix("note ") {
                let body = String(line.dropFirst(5))
                if let cx = cursorX, let cy = cursorY {
                    markers.append(SpatialActionMarker(
                        stepOrder: stepCounter,
                        x: cx,
                        y: cy,
                        style: .note,
                        label: L("Screen Note", "屏幕便签")
                    ))
                    stepCounter += 1
                    cursorConsumed = true
                }
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "note",
                    summary: L("Screen note: \(body)", "屏幕便签: \(body)"),
                    symbolName: "note.text"
                ))
                continue
            }

            if line.hasPrefix("draw ") {
                let coords = line.dropFirst(5).split(separator: " ")
                var pts: [(Double, Double)] = []
                for c in coords {
                    if let (px, py, _) = parseXYPair(String(c)) {
                        pts.append((px, py))
                    }
                }
                if pts.count >= 2 {
                    for i in 0..<(pts.count - 1) {
                        paths.append(SpatialActionPath(
                            fromX: pts[i].0,
                            fromY: pts[i].1,
                            toX: pts[i + 1].0,
                            toY: pts[i + 1].1,
                            isInk: true
                        ))
                    }
                }
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "draw",
                    summary: L("Screen ink stroke (\(pts.count) pts)", "屏幕画笔标注 (\(pts.count) 点)"),
                    symbolName: "pencil.tip.crop.circle"
                ))
                continue
            }

            if line == "finish" {
                commands.append(ParsedOgCommand(
                    lineNumber: ln,
                    rawLine: line,
                    verb: "finish",
                    summary: L("Mark visual task completed", "宣告当前视觉任务完成"),
                    symbolName: "checkmark.seal.fill"
                ))
                continue
            }

            commands.append(ParsedOgCommand(
                lineNumber: ln,
                rawLine: line,
                verb: String(line.split(separator: " ").first ?? "cmd"),
                summary: line,
                symbolName: "terminal"
            ))
        }

        if let cx = cursorX, let cy = cursorY, !cursorConsumed {
            markers.append(SpatialActionMarker(
                stepOrder: stepCounter,
                x: cx,
                y: cy,
                style: .moveOnly,
                label: "\(L("Move", "移动")) (\(Int(cx)), \(Int(cy)))"
            ))
        }

        return (commands, markers, paths, keystrokes)
    }

    private static func parseXYPair(_ raw: String) -> (Double, Double, Bool)? {
        let parts = raw.split(separator: ",")
        guard parts.count == 2 else { return nil }
        let sx = String(parts[0]).trimmingCharacters(in: .whitespaces)
        let sy = String(parts[1]).trimmingCharacters(in: .whitespaces)
        let isRel = sx.hasPrefix("+") || sx.hasPrefix("-") || sy.hasPrefix("+") || sy.hasPrefix("-")
        guard let x = Double(sx), let y = Double(sy) else { return nil }
        return (x, y, isRel)
    }

    private static func parseScrollDelta(_ raw: String) -> (Int, Int) {
        let parts = raw.split(separator: ",")
        if parts.count == 2,
           let dx = Int(parts[0].trimmingCharacters(in: .whitespaces)),
           let dy = Int(parts[1].trimmingCharacters(in: .whitespaces)) {
            return (dx, dy)
        }
        if let dy = Int(raw) {
            return (0, dy)
        }
        return (0, 0)
    }
}

// MARK: - Frame-Accurate MP4 / MJPEG Decoder (`AVAssetReader` indexed by `frame_index`)

actor VideoFrameExtractor {
    private var sessionFrameCache: [URL: [NSImage]] = [:]

    func frameImage(from mediaURL: URL, frameIndex: Int) async -> NSImage? {
        if let cached = sessionFrameCache[mediaURL] {
            guard frameIndex >= 0 && frameIndex < cached.count else { return cached.last }
            return cached[frameIndex]
        }

        let ext = mediaURL.pathExtension.lowercased()
        if ext == "mp4" || ext == "mov" {
            if FileManager.default.fileExists(atPath: mediaURL.path),
               let decoded = await decodeAllFramesFromMP4(url: mediaURL), !decoded.isEmpty {
                sessionFrameCache[mediaURL] = decoded
                return (frameIndex >= 0 && frameIndex < decoded.count) ? decoded[frameIndex] : decoded.last
            }
        } else if ext == "mjpeg" || ext == "mjpg" {
            if FileManager.default.fileExists(atPath: mediaURL.path) {
                let decoded = decodeAllFramesFromMJPEG(url: mediaURL)
                if !decoded.isEmpty {
                    sessionFrameCache[mediaURL] = decoded
                    return (frameIndex >= 0 && frameIndex < decoded.count) ? decoded[frameIndex] : decoded.last
                }
            }
        }

        return nil
    }

    func invalidateCache(for url: URL? = nil) {
        if let url {
            sessionFrameCache = sessionFrameCache.filter { !$0.key.path.hasPrefix(url.path) }
        } else {
            sessionFrameCache.removeAll()
        }
    }

    private func decodeAllFramesFromMP4(url: URL) async -> [NSImage]? {
        let asset = AVURLAsset(url: url)
        guard let tracks = try? await asset.loadTracks(withMediaType: .video),
              let track = tracks.first,
              let reader = try? AVAssetReader(asset: asset) else {
            return nil
        }

        let settings: [String: Any] = [
            kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_32BGRA
        ]
        let output = AVAssetReaderTrackOutput(track: track, outputSettings: settings)
        output.alwaysCopiesSampleData = false
        guard reader.canAdd(output) else { return nil }
        reader.add(output)
        guard reader.startReading() else { return nil }

        let ciContext = CIContext(options: nil)
        var timedImages: [(Double, NSImage)] = []

        while let sampleBuffer = output.copyNextSampleBuffer() {
            let pts = CMSampleBufferGetPresentationTimeStamp(sampleBuffer).seconds
            guard let pixelBuffer = CMSampleBufferGetImageBuffer(sampleBuffer) else { continue }
            let width = CVPixelBufferGetWidth(pixelBuffer)
            let height = CVPixelBufferGetHeight(pixelBuffer)
            let ciImage = CIImage(cvPixelBuffer: pixelBuffer)
            if let cgImage = ciContext.createCGImage(ciImage, from: CGRect(x: 0, y: 0, width: width, height: height)) {
                let nsImage = NSImage(cgImage: cgImage, size: NSSize(width: width, height: height))
                timedImages.append((pts, nsImage))
            }
        }

        timedImages.sort { $0.0 < $1.0 }
        return timedImages.map(\.1)
    }

    private func decodeAllFramesFromMJPEG(url: URL) -> [NSImage] {
        guard let data = try? Data(contentsOf: url), data.count > 4 else { return [] }
        let bytes = [UInt8](data)
        var images: [NSImage] = []
        var soiIndex: Int?
        var i = 0
        while i < bytes.count - 1 {
            if bytes[i] == 0xFF && bytes[i + 1] == 0xD8 && soiIndex == nil {
                soiIndex = i
                i += 2
                continue
            }
            if bytes[i] == 0xFF && bytes[i + 1] == 0xD9, let start = soiIndex {
                let slice = Data(bytes[start...(i + 1)])
                if let img = NSImage(data: slice) {
                    images.append(img)
                }
                soiIndex = nil
                i += 2
                continue
            }
            i += 1
        }
        return images
    }
}

// MARK: - Trajectory Archive Store

@MainActor
final class TrajectoryStore: ObservableObject {
    @Published var traceRootURL: URL
    @Published var sessions: [TrajectorySummaryItem] = []
    @Published var selectedSessionID: String?
    @Published var loadedDetail: LoadedTrajectoryDetail?
    @Published var selectedCuaTurnIndex: Int = 0
    @Published var selectedTimelineEntryID: String?
    @Published var currentFrameImage: NSImage?
    @Published var isDecodingFrame: Bool = false
    @Published var searchText: String = ""
    @Published var hideConnectOnlySessions: Bool = true
    @Published var timelineFilter: TimelineCategoryFilter = .all
    @Published var showSpatialOverlay: Bool = true
    @Published var stageMode: VisualStageMode = .stepInspector
    @Published var videoSourceKind: VideoSourceKind = .omniFullSession
    @Published var inspectorTab: TrajectoryInspectorTab = .metrics
    @Published var showInspector: Bool = true
    @Published var sessionPendingDelete: TrajectorySummaryItem?
    @Published var activeAudioTrack: ActiveAudioKind?
    @Published var videoPlayer: AVPlayer?

    private var audioPlayer: AVPlayer?
    private var audioEndObserver: NSObjectProtocol?
    private let frameExtractor = VideoFrameExtractor()
    let adminBaseURL: String

    enum TimelineCategoryFilter: String, CaseIterable, Identifiable {
        case all
        case cuaOnly
        case omniOnly
        var id: String { rawValue }
        var label: String {
            switch self {
            case .all: return L("All", "全部")
            case .cuaOnly: return L("Visual Actions", "视觉动作")
            case .omniOnly: return L("Voice & Dispatch", "语音与派单")
            }
        }
    }

    enum VisualStageMode: String, CaseIterable, Identifiable {
        case stepInspector
        case screenVideo
        var id: String { rawValue }
        var label: String {
            switch self {
            case .stepInspector: return L("Step Inspector", "帧级动作检视")
            case .screenVideo: return L("Screen Replay", "全程屏幕回放")
            }
        }
    }

    enum VideoSourceKind: String, CaseIterable, Identifiable {
        case omniFullSession
        case cuaDecisionFrames
        var id: String { rawValue }
        var label: String {
            switch self {
            case .omniFullSession: return L("Full Session (1 fps)", "全程画面 (1 fps)")
            case .cuaDecisionFrames: return L("Decision Frames (2 fps)", "决策抽帧 (2 fps)")
            }
        }
    }

    enum TrajectoryInspectorTab: String, CaseIterable, Identifiable {
        case metrics
        case actions
        case prompt
        var id: String { rawValue }
        var label: String {
            switch self {
            case .metrics: return L("Latency", "时延与概览")
            case .actions: return L("Actions", "动作与回执")
            case .prompt: return L("Request", "模型请求")
            }
        }
    }

    enum ActiveAudioKind: Equatable {
        case mic
        case tts
    }

    init(initialTraceRoot: URL, adminBaseURL: String = "http://127.0.0.1:8766") {
        self.traceRootURL = initialTraceRoot
        self.adminBaseURL = adminBaseURL
        reloadSessions()
    }

    var filteredSessions: [TrajectorySummaryItem] {
        sessions.filter { item in
            if hideConnectOnlySessions && item.isConnectOnly {
                return false
            }
            let q = searchText.trimmingCharacters(in: .whitespacesAndNewlines)
            if q.isEmpty { return true }
            return item.headline.localizedCaseInsensitiveContains(q)
                || item.sessionID.localizedCaseInsensitiveContains(q)
                || item.folderName.localizedCaseInsensitiveContains(q)
        }
    }

    var selectedCuaTurn: CuaTurnRecordItem? {
        guard let turns = loadedDetail?.cuaTurns, !turns.isEmpty else { return nil }
        let clamped = max(0, min(selectedCuaTurnIndex, turns.count - 1))
        return turns[clamped]
    }

    var selectedOmniEvent: OmniTimelineEventItem? {
        guard let entryID = selectedTimelineEntryID,
              entryID.hasPrefix("omni_"),
              let idx = Int(entryID.dropFirst(5)),
              let events = loadedDetail?.omniEvents else {
            return nil
        }
        return events.first(where: { $0.id == idx })
    }

    var filteredTimeline: [UnifiedTimelineEntry] {
        guard let all = loadedDetail?.unifiedTimeline else { return [] }
        switch timelineFilter {
        case .all:
            return all
        case .cuaOnly:
            return all.filter {
                if case .cua = $0 { return true }
                return false
            }
        case .omniOnly:
            return all.filter {
                if case .omni = $0 { return true }
                return false
            }
        }
    }

    func updateTraceRootIfNeeded(_ path: String) {
        guard !path.isEmpty else { return }
        let candidate = URL(fileURLWithPath: path)
        if candidate.standardizedFileURL != traceRootURL.standardizedFileURL,
           FileManager.default.fileExists(atPath: candidate.path) {
            self.traceRootURL = candidate
            reloadSessions()
        }
    }

    func chooseCustomTraceDirectory() {
        let panel = NSOpenPanel()
        panel.title = L("Choose SkyBridge Trajectory Directory", "选择 SkyBridge 历史轨迹目录")
        panel.canChooseFiles = false
        panel.canChooseDirectories = true
        panel.allowsMultipleSelection = false
        panel.directoryURL = traceRootURL
        if panel.runModal() == .OK, let chosen = panel.url {
            self.traceRootURL = chosen
            Task { await frameExtractor.invalidateCache() }
            reloadSessions()
        }
    }

    func reloadSessions() {
        Task {
            if let apiItems = await fetchSessionsFromBridgeAPI() {
                applyLoadedSessions(apiItems)
                return
            }
            let localItems = Self.scanLocalSessions(at: traceRootURL)
            applyLoadedSessions(localItems)
        }
    }

    private func applyLoadedSessions(_ items: [TrajectorySummaryItem]) {
        self.sessions = items

        let visible = filteredSessions
        if let current = selectedSessionID, visible.contains(where: { $0.id == current }) {
            loadSessionDetail(id: current)
        } else if let first = visible.first ?? items.first {
            if hideConnectOnlySessions && first.isConnectOnly && visible.isEmpty {
                hideConnectOnlySessions = false
            }
            selectedSessionID = first.id
            loadSessionDetail(id: first.id)
        } else {
            selectedSessionID = nil
            loadedDetail = nil
            currentFrameImage = nil
        }
    }

    private func fetchSessionsFromBridgeAPI() async -> [TrajectorySummaryItem]? {
        guard let url = URL(string: "\(adminBaseURL)/admin/v1/trajectories") else { return nil }
        var req = URLRequest(url: url)
        req.timeoutInterval = 2.0
        guard let (data, resp) = try? await URLSession.shared.data(for: req),
              let http = resp as? HTTPURLResponse, http.statusCode == 200,
              let rootObj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any],
              let arr = rootObj["sessions"] as? [[String: Any]] else {
            return nil
        }

        var items: [TrajectorySummaryItem] = []
        for obj in arr {
            guard let folderName = obj["folder_name"] as? String else { continue }
            let folderPath = (obj["folder_path"] as? String) ?? traceRootURL.appendingPathComponent(folderName).path
            let folderURL = URL(fileURLWithPath: folderPath)
            let sessionID = (obj["session_id"] as? String) ?? folderName
            let startedMs = (obj["started_unix_ms"] as? NSNumber)?.uint64Value ?? 0
            let endedMs = (obj["ended_unix_ms"] as? NSNumber)?.uint64Value ?? startedMs
            let durationMs = (obj["duration_ms"] as? NSNumber)?.uint64Value ?? (endedMs >= startedMs ? (endedMs - startedMs) : 0)
            let headline = (obj["headline"] as? String) ?? L("Connection Probe Session", "预检建连会话")
            let statusStr = (obj["status"] as? String) ?? "completed"
            let status = SessionOutcomeStatus(rawValue: statusStr) ?? .completed
            let cuaCount = (obj["cua_turn_count"] as? NSNumber)?.intValue ?? 0
            let uttCount = (obj["utterance_count"] as? NSNumber)?.intValue ?? 0
            let toolCount = (obj["tool_call_count"] as? NSNumber)?.intValue ?? 0
            let avgTtft = (obj["avg_ttft_ms"] as? NSNumber)?.doubleValue
            let totalBytes = (obj["total_bytes"] as? NSNumber)?.uint64Value ?? 0
            let source = (obj["source"] as? String) ?? "agent_server"
            let agentName = (obj["agent_name"] as? String) ?? ""
            let voiceModel = (obj["voice_model"] as? String) ?? (obj["omni_model"] as? String) ?? ""
            let cuaModel = (obj["cua_model"] as? String) ?? ""
            let hasCuaVideo = (obj["has_cua_video"] as? Bool) ?? false
            let hasOmniVideo = (obj["has_omni_video"] as? Bool) ?? false
            let hasMicAudio = (obj["has_mic_audio"] as? Bool) ?? false
            let hasTtsAudio = (obj["has_tts_audio"] as? Bool) ?? false
            let filesObj = obj["files"] as? [String: Any]
            let cuaVideoFile = filesObj?["cua_video"] as? String
            let voiceVideoFile = filesObj?["voice_video"] as? String
            let micAudioFile = filesObj?["mic_audio"] as? String
            let ttsAudioFile = filesObj?["tts_audio"] as? String

            items.append(TrajectorySummaryItem(
                folderName: folderName,
                folderURL: folderURL,
                sessionID: sessionID,
                startedUnixMs: startedMs,
                endedUnixMs: endedMs,
                durationMs: durationMs,
                headline: headline,
                status: status,
                cuaTurnCount: cuaCount,
                utteranceCount: uttCount,
                toolCallCount: toolCount,
                avgTtftMs: avgTtft,
                totalBytes: totalBytes,
                source: source,
                agentName: agentName,
                omniModel: voiceModel,
                cuaModel: cuaModel,
                hasCuaVideo: hasCuaVideo,
                hasOmniVideo: hasOmniVideo,
                hasMicAudio: hasMicAudio,
                hasTtsAudio: hasTtsAudio,
                cuaVideoFile: cuaVideoFile,
                voiceVideoFile: voiceVideoFile,
                micAudioFile: micAudioFile,
                ttsAudioFile: ttsAudioFile
            ))
        }
        return items
    }

    private static func scanLocalSessions(at root: URL) -> [TrajectorySummaryItem] {
        let fm = FileManager.default
        guard let urls = try? fm.contentsOfDirectory(
            at: root,
            includingPropertiesForKeys: [.isDirectoryKey],
            options: [.skipsHiddenFiles]
        ) else {
            return []
        }

        var items: [TrajectorySummaryItem] = []
        for url in urls {
            var isDir: ObjCBool = false
            guard fm.fileExists(atPath: url.path, isDirectory: &isDir), isDir.boolValue else { continue }
            if let summary = Self.parseSessionSummary(at: url) {
                items.append(summary)
            }
        }

        items.sort {
            if $0.startedUnixMs != $1.startedUnixMs {
                return $0.startedUnixMs > $1.startedUnixMs
            }
            return $0.folderName > $1.folderName
        }
        return items
    }

    func selectSession(_ id: String?) {
        guard selectedSessionID != id else { return }
        selectedSessionID = id
        stopAudioPlayback()
        if let id {
            loadSessionDetail(id: id)
        } else {
            loadedDetail = nil
            currentFrameImage = nil
            videoPlayer = nil
        }
    }

    func selectCuaTurn(at index: Int) {
        guard let turns = loadedDetail?.cuaTurns, !turns.isEmpty else { return }
        let clamped = max(0, min(index, turns.count - 1))
        selectedCuaTurnIndex = clamped
        selectedTimelineEntryID = "cua_\(clamped)"
        loadFrameForCurrentTurn()
    }

    func selectTimelineEntry(_ entry: UnifiedTimelineEntry) {
        selectedTimelineEntryID = entry.id
        switch entry {
        case .cua(let turn):
            selectedCuaTurnIndex = turn.index
            if stageMode == .screenVideo {
                stageMode = .stepInspector
            }
            loadFrameForCurrentTurn()
        case .omni:
            break
        }
    }

    func stepTurn(delta: Int) {
        selectCuaTurn(at: selectedCuaTurnIndex + delta)
    }

    func deleteSession(_ item: TrajectorySummaryItem) {
        stopAudioPlayback()
        videoPlayer?.pause()
        videoPlayer = nil
        Task {
            await frameExtractor.invalidateCache(for: item.folderURL)
            if let encoded = item.folderName.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed),
               let url = URL(string: "\(adminBaseURL)/admin/v1/trajectories/\(encoded)") {
                var req = URLRequest(url: url)
                req.httpMethod = "DELETE"
                _ = try? await URLSession.shared.data(for: req)
            }
            try? FileManager.default.removeItem(at: item.folderURL)
            let remoteCacheDir = Self.remoteCacheDirectory(for: item.folderName)
            try? FileManager.default.removeItem(at: remoteCacheDir)
            reloadSessions()
        }
    }

    func revealInFinder(_ item: TrajectorySummaryItem? = nil) {
        if let target = item ?? loadedDetail?.summary {
            if FileManager.default.fileExists(atPath: target.folderURL.path) {
                NSWorkspace.shared.activateFileViewerSelecting([target.folderURL])
            } else {
                let cacheDir = Self.remoteCacheDirectory(for: target.folderName)
                if FileManager.default.fileExists(atPath: cacheDir.path) {
                    NSWorkspace.shared.open(cacheDir)
                } else {
                    NSWorkspace.shared.open(traceRootURL)
                }
            }
        } else {
            NSWorkspace.shared.open(traceRootURL)
        }
    }

    private static func remoteCacheDirectory(for folderName: String) -> URL {
        FileManager.default.temporaryDirectory
            .appendingPathComponent("SkyBridgeRemoteCache", isDirectory: true)
            .appendingPathComponent(folderName, isDirectory: true)
    }

    private func resolveMediaURL(for summary: TrajectorySummaryItem, candidates: [String]) async -> URL? {
        let fm = FileManager.default
        for name in candidates where !name.isEmpty {
            let local = summary.folderURL.appendingPathComponent(name)
            if fm.fileExists(atPath: local.path) {
                return local
            }
        }
        guard let folderEnc = summary.folderName.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed) else {
            return nil
        }
        let cacheDir = Self.remoteCacheDirectory(for: summary.folderName)
        for name in candidates where !name.isEmpty {
            let cached = cacheDir.appendingPathComponent(name)
            if fm.fileExists(atPath: cached.path) {
                return cached
            }
            guard let fileEnc = name.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed),
                  let url = URL(string: "\(adminBaseURL)/admin/v1/trajectories/\(folderEnc)/files/\(fileEnc)") else {
                continue
            }
            var req = URLRequest(url: url)
            req.timeoutInterval = 25.0
            if let (data, resp) = try? await URLSession.shared.data(for: req),
               let http = resp as? HTTPURLResponse, http.statusCode == 200, !data.isEmpty {
                try? fm.createDirectory(at: cacheDir, withIntermediateDirectories: true)
                try? data.write(to: cached, options: .atomic)
                return cached
            }
        }
        return nil
    }

    func toggleAudioPlayback(_ kind: ActiveAudioKind) {
        if activeAudioTrack == kind {
            stopAudioPlayback()
            return
        }
        stopAudioPlayback()
        guard let summary = loadedDetail?.summary else { return }
        let candidates: [String]
        if kind == .mic {
            candidates = [summary.micAudioFile ?? "", "voice_mic.m4a", "omni_mic.m4a"]
        } else {
            candidates = [summary.ttsAudioFile ?? "", "voice_tts.m4a", "omni_tts.m4a"]
        }
        Task { [weak self] in
            guard let self else { return }
            guard let fileURL = await self.resolveMediaURL(for: summary, candidates: candidates) else { return }
            let playerItem = AVPlayerItem(url: fileURL)
            let player = AVPlayer(playerItem: playerItem)
            self.audioEndObserver = NotificationCenter.default.addObserver(
                forName: .AVPlayerItemDidPlayToEndTime,
                object: playerItem,
                queue: .main
            ) { [weak self] _ in
                Task { @MainActor in
                    self?.activeAudioTrack = nil
                }
            }
            self.audioPlayer = player
            self.activeAudioTrack = kind
            player.play()
        }
    }

    func stopAudioPlayback() {
        audioPlayer?.pause()
        audioPlayer = nil
        if let obs = audioEndObserver {
            NotificationCenter.default.removeObserver(obs)
            audioEndObserver = nil
        }
        activeAudioTrack = nil
    }

    func refreshVideoPlayerSource() {
        videoPlayer?.pause()
        guard let summary = loadedDetail?.summary else {
            videoPlayer = nil
            return
        }
        let voiceCandidates = [summary.voiceVideoFile ?? "", "voice_frames.mp4", "omni_frames.mp4"]
        let cuaCandidates = [summary.cuaVideoFile ?? "", "cua_frames.mp4"]
        let ordered = (videoSourceKind == .omniFullSession)
            ? (voiceCandidates + cuaCandidates)
            : (cuaCandidates + voiceCandidates)
        let sessionFolder = summary.folderName

        Task {
            let chosenURL = await resolveMediaURL(for: summary, candidates: ordered)
            guard self.loadedDetail?.summary.folderName == sessionFolder else { return }
            if let url = chosenURL {
                self.videoPlayer = AVPlayer(url: url)
            } else {
                self.videoPlayer = nil
            }
        }
    }

    private func loadSessionDetail(id: String) {
        guard let summary = sessions.first(where: { $0.id == id }) else { return }
        Task { await frameExtractor.invalidateCache(for: summary.folderURL) }
        let localMeta = summary.folderURL.appendingPathComponent("session_meta.json")
        if FileManager.default.fileExists(atPath: localMeta.path) {
            let detail = Self.parseFullDetail(summary: summary)
            applyLoadedDetail(detail)
            return
        }

        // Remote Agent Server trajectory -> fetch full detail JSON via Bridge proxy
        let folderName = summary.folderName
        Task {
            guard let detail = await fetchRemoteDetailFromBridgeAPI(summary: summary) else { return }
            guard self.selectedSessionID == folderName else { return }
            applyLoadedDetail(detail)
        }
    }

    private func applyLoadedDetail(_ detail: LoadedTrajectoryDetail) {
        self.loadedDetail = detail
        self.selectedCuaTurnIndex = 0
        if !detail.cuaTurns.isEmpty {
            self.selectedTimelineEntryID = "cua_0"
            if stageMode == .screenVideo && !detail.summary.hasOmniVideo && !detail.summary.hasCuaVideo {
                stageMode = .stepInspector
            }
            loadFrameForCurrentTurn()
        } else {
            self.selectedTimelineEntryID = detail.unifiedTimeline.first?.id
            self.currentFrameImage = nil
        }
        refreshVideoPlayerSource()
    }

    private func fetchRemoteDetailFromBridgeAPI(summary: TrajectorySummaryItem) async -> LoadedTrajectoryDetail? {
        guard let encoded = summary.folderName.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed),
              let url = URL(string: "\(adminBaseURL)/admin/v1/trajectories/\(encoded)") else {
            return nil
        }
        var req = URLRequest(url: url)
        req.timeoutInterval = 5.0
        guard let (data, resp) = try? await URLSession.shared.data(for: req),
              let http = resp as? HTTPURLResponse, http.statusCode == 200,
              let rootObj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any],
              let detailObj = rootObj["detail"] as? [String: Any] else {
            return nil
        }

        let metaDict = (detailObj["meta"] as? [String: Any]) ?? [:]
        let contextText = (metaDict["context"] as? String) ?? ""
        let reasoningEffort = (metaDict["reasoning_effort"] as? String) ?? "default"
        let enabledHotkeys = (metaDict["enabled_symbolic_hotkeys"] as? [String]) ?? []

        let rawTurns = (detailObj["cua_turns"] as? [[String: Any]]) ?? []
        let cuaTurns = rawTurns.enumerated().map { idx, obj in
            Self.parseCuaTurnObject(obj, index: idx, fallbackUnixMs: summary.startedUnixMs)
        }

        let rawEvents = (detailObj["omni_events"] as? [[String: Any]]) ?? []
        var omniEvents: [OmniTimelineEventItem] = []
        for (idx, evObj) in rawEvents.enumerated() {
            let kindStr = (evObj["kind"] as? String) ?? "assistant_text"
            let kind: OmniEventKind
            switch kindStr {
            case "user_speech": kind = .userSpeech
            case "user_text": kind = .userText
            case "tool_call": kind = .toolCall
            case "task_update": kind = .taskUpdate
            case "assistant_speech": kind = .assistantSpeech
            case "error": kind = .error
            default: kind = .assistantText
            }
            let rawEv = (evObj["raw_event"] as? [String: Any]) ?? [:]
            omniEvents.append(OmniTimelineEventItem(
                id: (evObj["index"] as? NSNumber)?.intValue ?? idx,
                unixMs: (evObj["unix_ms"] as? NSNumber)?.uint64Value ?? summary.startedUnixMs,
                direction: (evObj["direction"] as? String) ?? "inbound",
                kind: kind,
                title: (evObj["title"] as? String) ?? kindStr,
                detail: (evObj["detail"] as? String) ?? "",
                rawPrettyJSON: Self.prettyJSONString(from: rawEv)
            ))
        }

        var unified: [UnifiedTimelineEntry] = omniEvents.map { .omni($0) } + cuaTurns.map { .cua($0) }
        unified.sort { $0.unixMs < $1.unixMs }

        return LoadedTrajectoryDetail(
            summary: summary,
            contextText: contextText,
            reasoningEffort: reasoningEffort,
            enabledHotkeys: enabledHotkeys,
            cuaTurns: cuaTurns,
            omniEvents: omniEvents,
            unifiedTimeline: unified
        )
    }

    private func loadFrameForCurrentTurn() {
        guard let summary = loadedDetail?.summary,
              let turn = selectedCuaTurn else {
            currentFrameImage = nil
            return
        }
        isDecodingFrame = true
        let folderName = summary.folderName
        let frameIdx = turn.frameIndex
        let candidates = [summary.cuaVideoFile ?? "", "cua_frames.mp4", "cua_frames.mjpeg"]
        Task {
            guard let mediaURL = await resolveMediaURL(for: summary, candidates: candidates) else {
                await MainActor.run {
                    if self.loadedDetail?.summary.folderName == folderName {
                        self.currentFrameImage = nil
                        self.isDecodingFrame = false
                    }
                }
                return
            }
            let img = await frameExtractor.frameImage(from: mediaURL, frameIndex: frameIdx)
            await MainActor.run {
                if self.loadedDetail?.summary.folderName == folderName && self.selectedCuaTurn?.frameIndex == frameIdx {
                    self.currentFrameImage = img
                    self.isDecodingFrame = false
                }
            }
        }
    }

    // MARK: - Fast Local Disk JSON / JSONL Parsers (v2 Standard + v1 Legacy Compatible)

    private static func firstExistingFile(in dirURL: URL, names: [String]) -> String? {
        let fm = FileManager.default
        for name in names {
            if fm.fileExists(atPath: dirURL.appendingPathComponent(name).path) {
                return name
            }
        }
        return nil
    }

    private static func parseSessionSummary(at dirURL: URL) -> TrajectorySummaryItem? {
        let fm = FileManager.default
        let metaURL = dirURL.appendingPathComponent("session_meta.json")
        guard let metaData = try? Data(contentsOf: metaURL),
              let meta = (try? JSONSerialization.jsonObject(with: metaData)) as? [String: Any] else {
            return nil
        }

        let folderName = dirURL.lastPathComponent
        let sessionID = (meta["session_id"] as? String) ?? folderName
        let startedMs = (meta["started_unix_ms"] as? NSNumber)?.uint64Value ?? 0
        let source = (meta["source"] as? String) ?? "agent_server"
        let agentName = (meta["agent_name"] as? String) ?? ""
        let voiceModel = (meta["voice_model"] as? String) ?? (meta["omni_model"] as? String) ?? ""
        let cuaModel = (meta["cua_model"] as? String) ?? ""

        var totalBytes: UInt64 = 0
        if let files = try? fm.contentsOfDirectory(at: dirURL, includingPropertiesForKeys: [.fileSizeKey]) {
            for f in files {
                if let sz = (try? f.resourceValues(forKeys: [.fileSizeKey]))?.fileSize {
                    totalBytes += UInt64(max(0, sz))
                }
            }
        }

        let cuaVideoFile = firstExistingFile(in: dirURL, names: ["cua_frames.mp4", "cua_frames.mjpeg"])
        let voiceVideoFile = firstExistingFile(in: dirURL, names: ["voice_frames.mp4", "voice_frames.mjpeg", "omni_frames.mp4", "omni_frames.mjpeg"])
        let micAudioFile = firstExistingFile(in: dirURL, names: ["voice_mic.m4a", "omni_mic.m4a"])
        let ttsAudioFile = firstExistingFile(in: dirURL, names: ["voice_tts.m4a", "omni_tts.m4a"])
        let cuaTurnsFile = firstExistingFile(in: dirURL, names: ["cua_turns.jsonl", "deepseek_cua_turns.jsonl"])
        let voiceEventsFile = firstExistingFile(in: dirURL, names: ["voice_events.jsonl", "omni_realtime_events.jsonl"])

        let hasCuaVideo = (cuaVideoFile != nil)
        let hasOmniVideo = (voiceVideoFile != nil)
        let hasMicAudio = (micAudioFile != nil)
        let hasTtsAudio = (ttsAudioFile != nil)

        var endedMs = startedMs
        var cuaTurnCount = 0
        var ttftSum = 0.0
        var ttftN = 0
        var firstSubgoal: String?
        var hasError = false
        var hasInterrupted = false
        var retriedCount = 0

        if let cuaTurnsFile,
           let cuaText = try? String(contentsOf: dirURL.appendingPathComponent(cuaTurnsFile), encoding: .utf8) {
            for line in cuaText.split(whereSeparator: \.isNewline) {
                guard let data = line.data(using: .utf8),
                      let obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any] else {
                    continue
                }
                cuaTurnCount += 1
                if let ts = (obj["unix_ms"] as? NSNumber)?.uint64Value {
                    endedMs = max(endedMs, ts)
                }
                if firstSubgoal == nil,
                   let sg = (obj["subgoal"] as? String)?.trimmingCharacters(in: .whitespacesAndNewlines),
                   !sg.isEmpty {
                    firstSubgoal = sg
                }
                if let resp = obj["response"] as? [String: Any] {
                    if let st = resp["status"] as? String, st.hasPrefix("error") {
                        hasError = true
                    }
                    if let st = resp["status"] as? String, st.hasPrefix("retried") {
                        retriedCount += 1
                    }
                    if let tel = resp["telemetry"] as? [String: Any],
                       let ttft = (tel["ttft_ms"] as? NSNumber)?.doubleValue {
                        ttftSum += ttft
                        ttftN += 1
                    }
                }
                if let exec = obj["client_execution"] as? [String: Any] {
                    let outcome = (exec["outcome"] as? String) ?? ""
                    if outcome.contains("interrupt") || outcome.contains("preempt") {
                        hasInterrupted = true
                    }
                    if let errs = exec["peer_errors"] as? [Any], !errs.isEmpty {
                        hasError = true
                    }
                }
            }
        }

        let omniEvents: [OmniTimelineEventItem]
        if let voiceEventsFile {
            omniEvents = parseOmniEvents(at: dirURL.appendingPathComponent(voiceEventsFile))
        } else {
            omniEvents = []
        }
        var firstUtterance: String?
        var utteranceCount = 0
        var toolCallCount = 0
        for ev in omniEvents {
            endedMs = max(endedMs, ev.unixMs)
            switch ev.kind {
            case .userSpeech, .userText:
                utteranceCount += 1
                if firstUtterance == nil && !ev.detail.isEmpty {
                    firstUtterance = ev.detail
                }
            case .toolCall:
                toolCallCount += 1
            case .error:
                hasError = true
            default:
                break
            }
        }

        let headline = firstUtterance ?? firstSubgoal ?? L("Connection Probe Session", "预检建连会话")
        let status: SessionOutcomeStatus
        if cuaTurnCount == 0 && utteranceCount == 0 && toolCallCount == 0 {
            status = .connectOnly
        } else if hasError {
            status = .error
        } else if (hasInterrupted && cuaTurnCount <= 1) || (cuaTurnCount > 0 && retriedCount == cuaTurnCount) {
            status = .interrupted
        } else {
            status = .completed
        }

        let avgTtft = ttftN > 0 ? (ttftSum / Double(ttftN)) : nil
        return TrajectorySummaryItem(
            folderName: folderName,
            folderURL: dirURL,
            sessionID: sessionID,
            startedUnixMs: startedMs,
            endedUnixMs: endedMs,
            durationMs: endedMs >= startedMs ? (endedMs - startedMs) : 0,
            headline: headline,
            status: status,
            cuaTurnCount: cuaTurnCount,
            utteranceCount: utteranceCount,
            toolCallCount: toolCallCount,
            avgTtftMs: avgTtft,
            totalBytes: totalBytes,
            source: source,
            agentName: agentName,
            omniModel: voiceModel,
            cuaModel: cuaModel,
            hasCuaVideo: hasCuaVideo,
            hasOmniVideo: hasOmniVideo,
            hasMicAudio: hasMicAudio,
            hasTtsAudio: hasTtsAudio,
            cuaVideoFile: cuaVideoFile,
            voiceVideoFile: voiceVideoFile,
            micAudioFile: micAudioFile,
            ttsAudioFile: ttsAudioFile
        )
    }

    private static func parseCuaTurnObject(_ obj: [String: Any], index idx: Int, fallbackUnixMs: UInt64) -> CuaTurnRecordItem {
        let turnNumber = (obj["turn_index"] as? NSNumber)?.intValue ?? (idx + 1)
        let taskID = (obj["task_id"] as? NSNumber)?.uint64Value ?? 0
        let unixMs = (obj["unix_ms"] as? NSNumber)?.uint64Value ?? fallbackUnixMs
        let subgoal = (obj["subgoal"] as? String) ?? ""
        let isVerif = (obj["is_verification"] as? Bool) ?? false

        let frameObj = (obj["frame"] as? [String: Any]) ?? [:]
        let frameIndex = (frameObj["frame_index"] as? NSNumber)?.intValue ?? idx
        let videoTimeSec = (frameObj["video_time_sec"] as? NSNumber)?.doubleValue ?? (Double(frameIndex) * 0.5)
        let frameWidth = (frameObj["width"] as? NSNumber)?.intValue ?? 1056
        let frameHeight = (frameObj["height"] as? NSNumber)?.intValue ?? 612
        let captureNtp = (frameObj["capture_ntp_ms"] as? NSNumber)?.int64Value
        let videoRef = (frameObj["video_ref"] as? String) ?? ""

        let respObj = (obj["response"] as? [String: Any]) ?? [:]
        let status = (respObj["status"] as? String) ?? "unknown"
        let rawContent = (respObj["raw_content"] as? String) ?? ""

        var telemetry: CuaTurnTelemetryItem?
        if let tel = respObj["telemetry"] as? [String: Any] {
            telemetry = CuaTurnTelemetryItem(
                ttftMs: (tel["ttft_ms"] as? NSNumber)?.doubleValue ?? 0,
                firstLineMs: (tel["first_line_ms"] as? NSNumber)?.doubleValue ?? 0,
                totalMs: (tel["total_ms"] as? NSNumber)?.doubleValue ?? 0,
                promptTokens: (tel["prompt_tokens"] as? NSNumber)?.intValue ?? 0,
                cachedTokens: (tel["cached_tokens"] as? NSNumber)?.intValue ?? 0,
                imageTokens: (tel["image_tokens"] as? NSNumber)?.intValue ?? 0,
                completionTokens: (tel["completion_tokens"] as? NSNumber)?.intValue ?? 0,
                chunkCount: (tel["chunk_count"] as? NSNumber)?.intValue ?? 0
            )
        }

        let execObj = (obj["client_execution"] as? [String: Any]) ?? [:]
        let outcome = (execObj["outcome"] as? String) ?? ""
        let peerErrors = (execObj["peer_errors"] as? [String]) ?? []

        let parsed = OgActionParser.parse(rawContent: rawContent)
        let reqBody = (obj["request_body"] as? [String: Any]) ?? [:]
        let promptMessages = parsePromptPreviews(from: reqBody)
        let prettyReq = prettyJSONString(from: reqBody)

        return CuaTurnRecordItem(
            index: idx,
            turnNumber: turnNumber,
            taskID: taskID,
            unixMs: unixMs,
            subgoal: subgoal,
            isVerification: isVerif,
            frameIndex: frameIndex,
            videoTimeSec: videoTimeSec,
            frameWidth: frameWidth,
            frameHeight: frameHeight,
            captureNtpMs: captureNtp,
            videoRef: videoRef,
            status: status,
            rawContent: rawContent,
            telemetry: telemetry,
            executionOutcome: outcome,
            peerErrors: peerErrors,
            parsedActions: parsed.commands,
            spatialMarkers: parsed.markers,
            spatialPaths: parsed.paths,
            keystrokeBadges: parsed.keystrokes,
            promptMessages: promptMessages,
            rawRequestPrettyJSON: prettyReq
        )
    }

    private static func parseFullDetail(summary: TrajectorySummaryItem) -> LoadedTrajectoryDetail {
        let metaURL = summary.folderURL.appendingPathComponent("session_meta.json")
        let metaDict = ((try? Data(contentsOf: metaURL)).flatMap {
            try? JSONSerialization.jsonObject(with: $0) as? [String: Any]
        }) ?? [:]

        let contextText = (metaDict["context"] as? String) ?? ""
        let reasoningEffort = (metaDict["reasoning_effort"] as? String) ?? "default"
        let enabledHotkeys = (metaDict["enabled_symbolic_hotkeys"] as? [String]) ?? []

        var cuaTurns: [CuaTurnRecordItem] = []
        if let cuaFile = firstExistingFile(in: summary.folderURL, names: ["cua_turns.jsonl", "deepseek_cua_turns.jsonl"]),
           let cuaText = try? String(contentsOf: summary.folderURL.appendingPathComponent(cuaFile), encoding: .utf8) {
            var idx = 0
            for line in cuaText.split(whereSeparator: \.isNewline) {
                guard let data = line.data(using: .utf8),
                      let obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any] else {
                    continue
                }
                cuaTurns.append(parseCuaTurnObject(obj, index: idx, fallbackUnixMs: summary.startedUnixMs))
                idx += 1
            }
        }

        let omniEvents: [OmniTimelineEventItem]
        if let voiceFile = firstExistingFile(in: summary.folderURL, names: ["voice_events.jsonl", "omni_realtime_events.jsonl"]) {
            omniEvents = parseOmniEvents(at: summary.folderURL.appendingPathComponent(voiceFile))
        } else {
            omniEvents = []
        }

        var unified: [UnifiedTimelineEntry] = omniEvents.map { .omni($0) } + cuaTurns.map { .cua($0) }
        unified.sort { $0.unixMs < $1.unixMs }

        return LoadedTrajectoryDetail(
            summary: summary,
            contextText: contextText,
            reasoningEffort: reasoningEffort,
            enabledHotkeys: enabledHotkeys,
            cuaTurns: cuaTurns,
            omniEvents: omniEvents,
            unifiedTimeline: unified
        )
    }

    private static func parsePromptPreviews(from requestBody: [String: Any]) -> [PromptMessagePreview] {
        guard let messages = requestBody["messages"] as? [[String: Any]] else { return [] }
        var result: [PromptMessagePreview] = []
        for msg in messages {
            let role = (msg["role"] as? String) ?? "user"
            if let text = msg["content"] as? String {
                result.append(PromptMessagePreview(role: role, textSummary: text, imageRefs: []))
            } else if let parts = msg["content"] as? [[String: Any]] {
                var texts: [String] = []
                var imgs: [String] = []
                for p in parts {
                    let pType = (p["type"] as? String) ?? ""
                    if pType == "text", let t = p["text"] as? String {
                        texts.append(t)
                    } else if pType == "image_url",
                              let imgObj = p["image_url"] as? [String: Any],
                              let u = imgObj["url"] as? String {
                        imgs.append(u)
                    }
                }
                result.append(PromptMessagePreview(
                    role: role,
                    textSummary: texts.joined(separator: "\n"),
                    imageRefs: imgs
                ))
            }
        }
        return result
    }

    private static func parseOmniEvents(at url: URL) -> [OmniTimelineEventItem] {
        guard let content = try? String(contentsOf: url, encoding: .utf8) else { return [] }
        var items: [OmniTimelineEventItem] = []
        var nextID = 0

        for line in content.split(whereSeparator: \.isNewline) {
            guard let data = line.data(using: .utf8),
                  let obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any],
                  let ev = obj["event"] as? [String: Any],
                  let evType = ev["type"] as? String else {
                continue
            }
            let unixMs = (obj["unix_ms"] as? NSNumber)?.uint64Value ?? 0
            let direction = (obj["direction"] as? String) ?? "inbound"

            var matched: (OmniEventKind, String, String)?
            switch evType {
            case "conversation.item.input_audio_transcription.completed":
                let tr = ((ev["transcript"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                if !tr.isEmpty {
                    let lang = (ev["language"] as? String) ?? ""
                    let base = L("User Voice", "用户语音指令")
                    let title = lang.isEmpty ? base : "\(base) · \(lang.uppercased())"
                    matched = (.userSpeech, title, tr)
                }
            case "conversation.item.create":
                if let item = ev["item"] as? [String: Any],
                   (item["type"] as? String) == "message" {
                    let role = (item["role"] as? String) ?? "user"
                    let txt = extractOmniItemText(item)
                    if txt.contains("[AUTHORITATIVE_UI_TASK_UPDATE]") {
                        let clean = txt.replacingOccurrences(of: "[AUTHORITATIVE_UI_TASK_UPDATE]", with: "").trimmingCharacters(in: .whitespacesAndNewlines)
                        matched = (.taskUpdate, L("CUA Result → Voice Model", "CUA 结果回传语音模型"), clean)
                    } else if role == "user" && !txt.isEmpty {
                        matched = (.userText, L("User Text Input", "用户文本输入"), txt)
                    }
                }
            case "response.function_call_arguments.done":
                let argsRaw = (ev["arguments"] as? String) ?? "{}"
                if let argsData = argsRaw.data(using: .utf8),
                   let argsDict = (try? JSONSerialization.jsonObject(with: argsData)) as? [String: Any] {
                    let intent = (argsDict["intent"] as? String) ?? (argsDict["action"] as? String) ?? "call"
                    let goal = (argsDict["goal"] as? String) ?? (argsDict["content"] as? String) ?? argsRaw
                    matched = (.toolCall, "\(L("Dispatch Visual Task", "派发视觉任务")) · \(intent)", goal)
                } else {
                    matched = (.toolCall, L("Dispatch Tool Call", "派发工具调用"), argsRaw)
                }
            case "response.audio_transcript.done":
                let tr = ((ev["transcript"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                if !tr.isEmpty {
                    matched = (.assistantSpeech, L("Voice Reply", "Omni 语音播报"), tr)
                }
            case "response.text.done":
                let tx = ((ev["text"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                if !tx.isEmpty {
                    matched = (.assistantText, L("Text Reply", "Omni 文本响应"), tx)
                }
            case "bridge.user_text":
                let tx = ((ev["text"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                if !tx.isEmpty {
                    matched = (.userText, L("User Text Input", "用户文本输入"), tx)
                }
            case "bridge.task_start":
                let title = (ev["title"] as? String) ?? L("WS Task", "WS 任务")
                let goal = (ev["goal_text"] as? String) ?? title
                matched = (.toolCall, "\(L("WS Task Started", "WS 任务启动")) · \(title)", goal)
            case "bridge.screen_note":
                let tx = ((ev["text"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                if !tx.isEmpty {
                    matched = (.assistantText, L("Screen Note", "屏幕悬浮笔记"), tx)
                }
            case "bridge.user_interrupted":
                let reason = (ev["reason"] as? String) ?? "interrupted"
                matched = (.taskUpdate, L("User Interrupted", "用户中断 / 接管"), reason)
            case "error":
                let msg = ((ev["error"] as? [String: Any])?["message"] as? String) ?? "Realtime Error"
                matched = (.error, L("Voice Channel Error", "实时语音通道异常"), msg)
            default:
                break
            }

            if let (kind, title, detail) = matched {
                items.append(OmniTimelineEventItem(
                    id: nextID,
                    unixMs: unixMs,
                    direction: direction,
                    kind: kind,
                    title: title,
                    detail: detail,
                    rawPrettyJSON: prettyJSONString(from: ev)
                ))
                nextID += 1
            }
        }
        return items
    }

    private static func extractOmniItemText(_ item: [String: Any]) -> String {
        if let arr = item["content"] as? [[String: Any]] {
            return arr.compactMap { part in
                (part["text"] as? String) ?? (part["transcript"] as? String)
            }
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
            .joined(separator: "\n")
        }
        return ((item["content"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
    }

    private static func prettyJSONString(from dict: [String: Any]) -> String {
        guard JSONSerialization.isValidJSONObject(dict),
              let data = try? JSONSerialization.data(withJSONObject: dict, options: [.prettyPrinted, .sortedKeys]),
              let str = String(data: data, encoding: .utf8) else {
            return "{}"
        }
        return str
    }
}
