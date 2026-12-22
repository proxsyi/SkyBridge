import AppKit
import AVFoundation
import AVKit
import SwiftUI

struct TrajectoryWindowView: View {
    @ObservedObject var store: TrajectoryStore
    @ObservedObject private var l10n = AppLocalization.shared

    private static let timeFormatter: DateFormatter = {
        let f = DateFormatter()
        f.dateFormat = "MM-dd HH:mm:ss"
        return f
    }()

    var body: some View {
        NavigationSplitView {
            sidebarColumn
                .navigationSplitViewColumnWidth(min: 248, ideal: 276, max: 330)
        } detail: {
            HStack(spacing: 0) {
                centerWorkspaceColumn
                    .frame(minWidth: 500, maxWidth: .infinity, maxHeight: .infinity)

                if store.showInspector {
                    Divider()
                    TrajectoryInspectorColumn(store: store)
                        .frame(width: 332)
                        .background(Color(nsColor: .windowBackgroundColor))
                }
            }
        }
        .searchable(text: $store.searchText, placement: .sidebar, prompt: l10n.text("Search voice commands, goals, or session ID", "搜索语音指令、目标或会话 ID"))
        .navigationTitle(windowTitle)
        .navigationSubtitle(windowSubtitle)
        .toolbar {
            ToolbarItemGroup(placement: .principal) {
                Picker(l10n.text("View Mode", "视图模式"), selection: $store.stageMode) {
                    ForEach(TrajectoryStore.VisualStageMode.allCases) { mode in
                        Text(mode.label).tag(mode)
                    }
                }
                .pickerStyle(.segmented)
                .frame(width: 240)
                .onChange(of: store.stageMode) { _, newValue in
                    if newValue == .screenVideo {
                        store.refreshVideoPlayerSource()
                    } else {
                        store.videoPlayer?.pause()
                    }
                }
            }

            ToolbarItemGroup(placement: .primaryAction) {
                if let summary = store.loadedDetail?.summary {
                    if summary.hasMicAudio {
                        Button {
                            store.toggleAudioPlayback(.mic)
                        } label: {
                            Label(
                                store.activeAudioTrack == .mic ? l10n.text("Stop Mic", "停止原声") : l10n.text("User Mic", "用户原声"),
                                systemImage: store.activeAudioTrack == .mic ? "stop.circle.fill" : "mic.fill"
                            )
                        }
                        .help(l10n.text("Play recorded 16 kHz user microphone audio", "播放录制的 16 kHz 用户麦克风原声"))
                    }

                    if summary.hasTtsAudio {
                        Button {
                            store.toggleAudioPlayback(.tts)
                        } label: {
                            Label(
                                store.activeAudioTrack == .tts ? l10n.text("Stop Voice", "停止播报") : l10n.text("Agent Voice", "语音播报"),
                                systemImage: store.activeAudioTrack == .tts ? "stop.circle.fill" : "waveform"
                            )
                        }
                        .help(l10n.text("Play recorded 24 kHz agent voice output", "播放录制的 24 kHz 模型合成语音"))
                    }
                }

                Button {
                    store.reloadSessions()
                } label: {
                    Label(l10n.text("Refresh", "刷新"), systemImage: "arrow.clockwise")
                }
                .keyboardShortcut("r", modifiers: [.command])
                .help(l10n.text("Rescan trajectory archive directory (⌘R)", "重新扫描轨迹归档目录 (⌘R)"))

                Button {
                    store.chooseCustomTraceDirectory()
                } label: {
                    Label(l10n.text("Open Folder", "打开目录"), systemImage: "folder")
                }
                .help(l10n.text("Choose another trajectory archive folder", "选择其他历史轨迹目录"))

                Button {
                    store.revealInFinder()
                } label: {
                    Label(l10n.text("Reveal in Finder", "在 Finder 中显示"), systemImage: "arrow.up.forward.app")
                }
                .help(l10n.text("Reveal current session folder in Finder", "在 Finder 中定位当前会话归档文件夹"))

                Button {
                    withAnimation(.snappy(duration: 0.2)) {
                        store.showInspector.toggle()
                    }
                } label: {
                    Label(l10n.text("Inspector", "检视器"), systemImage: "sidebar.right")
                }
                .help(l10n.text("Toggle right inspector panel", "显示或隐藏右侧检视器"))
            }
        }
        .confirmationDialog(
            l10n.text("Delete this trajectory session?", "确认删除该条历史轨迹？"),
            isPresented: Binding(
                get: { store.sessionPendingDelete != nil },
                set: { if !$0 { store.sessionPendingDelete = nil } }
            ),
            presenting: store.sessionPendingDelete
        ) { item in
            Button(l10n.text("Delete Permanently", "移到废纸篓 / 永久删除"), role: .destructive) {
                store.deleteSession(item)
                store.sessionPendingDelete = nil
            }
            Button(l10n.text("Cancel", "取消"), role: .cancel) {
                store.sessionPendingDelete = nil
            }
        } message: { item in
            Text(l10n.text(
                "This removes recorded video and request logs for \"\(item.headline)\" (\(item.sessionID)).",
                "将删除会话 “\(item.headline)” (\(item.sessionID)) 的本地视频与请求记录。"
            ))
        }
    }

    private var windowTitle: String {
        store.loadedDetail?.summary.headline ?? l10n.text("SkyBridge Trajectories", "SkyBridge 历史轨迹")
    }

    private var windowSubtitle: String {
        guard let s = store.loadedDetail?.summary else {
            return store.traceRootURL.path
        }
        return l10n.text(
            "\(s.sessionID) · \(s.cuaTurnCount) visual turns · \(s.formattedDuration) · \(s.formattedBytes)",
            "\(s.sessionID) · \(s.cuaTurnCount) 步视觉决策 · \(s.formattedDuration) · \(s.formattedBytes)"
        )
    }

    // MARK: - Left Sidebar

    private var sidebarColumn: some View {
        VStack(spacing: 0) {
            HStack(spacing: 8) {
                Toggle(isOn: $store.hideConnectOnlySessions) {
                    Text(l10n.text("Hide probe-only sessions", "隐藏预检空会话"))
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                .toggleStyle(.checkbox)
                .controlSize(.small)
                .onChange(of: store.hideConnectOnlySessions) { _, _ in
                    if let sel = store.selectedSessionID,
                       !store.filteredSessions.contains(where: { $0.id == sel }) {
                        store.selectSession(store.filteredSessions.first?.id)
                    }
                }

                Spacer()

                Text("\(store.filteredSessions.count) / \(store.sessions.count)")
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.tertiary)
                    .padding(.horizontal, 6)
                    .padding(.vertical, 2)
                    .background(.quaternary.opacity(0.6), in: Capsule())
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 8)

            Divider()

            if store.filteredSessions.isEmpty {
                ContentUnavailableView(
                    l10n.text("No Matching Trajectories", "暂无匹配的轨迹会话"),
                    systemImage: "clock.arrow.circlepath",
                    description: Text(store.sessions.isEmpty
                        ? l10n.text("Recorded screen frames and model requests from SkyBridge runs will appear here automatically.", "通过 SkyBridge 执行任务后，完整的屏幕抽帧视频与模型请求将自动归档于此。")
                        : l10n.text("Try unchecking \"Hide probe-only sessions\" or clearing your search query.", "可尝试取消勾选“隐藏预检空会话”或清空搜索词。"))
                )
            } else {
                List(
                    store.filteredSessions,
                    selection: Binding(
                        get: { store.selectedSessionID },
                        set: { store.selectSession($0) }
                    )
                ) { item in
                    SessionSidebarRow(item: item, formattedDate: Self.timeFormatter.string(from: item.startedDate))
                        .tag(item.id)
                        .contextMenu {
                            Button(l10n.text("Reveal in Finder", "在 Finder 中显示")) {
                                store.revealInFinder(item)
                            }
                            Button(l10n.text("Copy Session ID", "复制 Session ID")) {
                                NSPasteboard.general.clearContents()
                                NSPasteboard.general.setString(item.sessionID, forType: .string)
                            }
                            Divider()
                            Button(l10n.text("Delete Trajectory…", "删除此条轨迹…"), role: .destructive) {
                                store.sessionPendingDelete = item
                            }
                        }
                }
                .listStyle(.sidebar)
            }
        }
    }

    // MARK: - Center Workspace (Visual Canvas + Unified Timeline)

    private var centerWorkspaceColumn: some View {
        VSplitView {
            VisualStageCanvas(store: store)
                .frame(minHeight: 300, idealHeight: 430, maxHeight: .infinity)

            UnifiedTimelinePane(store: store)
                .frame(minHeight: 190, idealHeight: 250, maxHeight: .infinity)
        }
    }
}

// MARK: - Sidebar Cell

private struct SessionSidebarRow: View {
    let item: TrajectorySummaryItem
    let formattedDate: String
    @ObservedObject private var l10n = AppLocalization.shared

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Image(systemName: item.status.symbolName)
                    .symbolRenderingMode(.hierarchical)
                    .foregroundStyle(item.status.tintColor)
                    .font(.caption)

                Text(item.headline)
                    .font(.subheadline.weight(.medium))
                    .lineLimit(1)

                if let badge = item.sourceBadgeLabel {
                    Text(badge)
                        .font(.system(size: 9, weight: .semibold))
                        .foregroundStyle(item.isRemote ? .purple : .teal)
                        .padding(.horizontal, 5)
                        .padding(.vertical, 1)
                        .background(
                            (item.isRemote ? Color.purple : Color.teal).opacity(0.12),
                            in: Capsule()
                        )
                }

                Spacer(minLength: 4)

                if item.cuaTurnCount > 0 {
                    Text(l10n.text(item.cuaTurnCount == 1 ? "1 step" : "\(item.cuaTurnCount) steps", "\(item.cuaTurnCount) 步"))
                        .font(.caption2.weight(.medium).monospacedDigit())
                        .foregroundStyle(.secondary)
                        .padding(.horizontal, 6)
                        .padding(.vertical, 1.5)
                        .background(.quaternary.opacity(0.65), in: Capsule())
                }
            }

            HStack(spacing: 6) {
                Text(formattedDate)
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.secondary)

                Text("·")
                    .font(.caption2)
                    .foregroundStyle(.tertiary)

                Text(item.formattedBytes)
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.secondary)

                if let ttft = item.avgTtftMs {
                    Spacer(minLength: 2)
                    Text(String(format: "TTFT %.0fms", ttft))
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(.tertiary)
                }
            }
        }
        .padding(.vertical, 3)
    }
}

// MARK: - Center Top: Visual Stage Canvas (1:1 Action Coordinate Overlay & Video Player)

private struct VisualStageCanvas: View {
    @ObservedObject var store: TrajectoryStore
    @ObservedObject private var l10n = AppLocalization.shared

    var body: some View {
        ZStack {
            Color(nsColor: .underPageBackgroundColor)

            if let detail = store.loadedDetail {
                switch store.stageMode {
                case .stepInspector:
                    stepInspectorContent(detail: detail)
                case .screenVideo:
                    screenVideoContent(detail: detail)
                }
            } else {
                ContentUnavailableView(
                    l10n.text("Select a Session", "选择左侧会话查看轨迹"),
                    systemImage: "viewfinder.rectangular",
                    description: Text(l10n.text("Inspect frame-accurate click coordinates, keystrokes, and full 1 fps screen replays.", "支持逐帧检视 CUA 像素落点、键盘输入流以及 1 fps 全程屏幕录像。"))
                )
            }
        }
    }

    @ViewBuilder
    private func stepInspectorContent(detail: LoadedTrajectoryDetail) -> some View {
        if let turn = store.selectedCuaTurn {
            VStack(spacing: 0) {
                stageHeaderBar(detail: detail, turn: turn)
                Divider()

                GeometryReader { geo in
                    ZStack {
                        if let nsImage = store.currentFrameImage {
                            let fw = CGFloat(max(1, turn.frameWidth))
                            let fh = CGFloat(max(1, turn.frameHeight))
                            let availW = max(1, geo.size.width - 28)
                            let availH = max(1, geo.size.height - 28)
                            let scale = min(availW / fw, availH / fh)
                            let drawW = fw * scale
                            let drawH = fh * scale
                            let originX = (geo.size.width - drawW) / 2.0
                            let originY = (geo.size.height - drawH) / 2.0

                            Image(nsImage: nsImage)
                                .resizable()
                                .interpolation(.high)
                                .frame(width: drawW, height: drawH)
                                .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                                .overlay(
                                    RoundedRectangle(cornerRadius: 8, style: .continuous)
                                        .strokeBorder(.white.opacity(0.16), lineWidth: 0.75)
                                )
                                .shadow(color: .black.opacity(0.22), radius: 12, y: 4)
                                .position(x: geo.size.width / 2.0, y: geo.size.height / 2.0)

                            if store.showSpatialOverlay {
                                SpatialOverlayCanvas(
                                    turn: turn,
                                    originX: originX,
                                    originY: originY,
                                    scale: scale,
                                    drawW: drawW,
                                    drawH: drawH
                                )
                            }
                        } else if store.isDecodingFrame {
                            ProgressView(l10n.text("Decoding frame #\(turn.frameIndex)…", "正在解码第 \(turn.frameIndex) 帧…"))
                                .controlSize(.regular)
                        } else {
                            ContentUnavailableView(
                                l10n.text("Frame Not Available", "未找到该轮抽帧画面"),
                                systemImage: "photo.badge.exclamationmark",
                                description: Text(turn.videoRef)
                            )
                        }
                    }
                }
            }
        } else {
            ContentUnavailableView(
                l10n.text("No Visual Action Turns", "该会话未触发 CUA 视觉动作轮"),
                systemImage: "waveform.badge.magnifyingglass",
                description: Text(detail.summary.hasOmniVideo
                    ? l10n.text("Switch to \"Screen Replay\" above to watch the 1 fps session recording.", "可切换顶部“全程屏幕回放”查看语音问答期间的 1 fps 屏幕录像。")
                    : l10n.text("This session is a connection probe or voice-only interaction.", "当前为建连预检或纯语音会话。"))
            )
        }
    }

    private func stageHeaderBar(detail: LoadedTrajectoryDetail, turn: CuaTurnRecordItem) -> some View {
        HStack(spacing: 10) {
            HStack(spacing: 4) {
                Button {
                    store.stepTurn(delta: -1)
                } label: {
                    Image(systemName: "chevron.left")
                }
                .buttonStyle(.bordered)
                .controlSize(.small)
                .disabled(store.selectedCuaTurnIndex <= 0)
                .keyboardShortcut("[", modifiers: [.command])

                Text(l10n.text("Step \(turn.index + 1) / \(detail.cuaTurns.count)", "步骤 \(turn.index + 1) / \(detail.cuaTurns.count)"))
                    .font(.caption.weight(.semibold).monospacedDigit())
                    .frame(minWidth: 74)

                Button {
                    store.stepTurn(delta: 1)
                } label: {
                    Image(systemName: "chevron.right")
                }
                .buttonStyle(.bordered)
                .controlSize(.small)
                .disabled(store.selectedCuaTurnIndex + 1 >= detail.cuaTurns.count)
                .keyboardShortcut("]", modifiers: [.command])
            }

            Text(turn.isVerification ? l10n.text("Verification", "结果校验轮") : l10n.text("Action Turn", "动作执行轮"))
                .font(.caption2.weight(.medium))
                .foregroundStyle(turn.isVerification ? .teal : .accentColor)
                .padding(.horizontal, 7)
                .padding(.vertical, 2)
                .background((turn.isVerification ? Color.teal : Color.accentColor).opacity(0.14), in: Capsule())

            Text(turn.subgoal)
                .font(.caption)
                .foregroundStyle(.secondary)
                .lineLimit(1)

            Spacer()

            Text(l10n.text("\(turn.frameWidth)×\(turn.frameHeight) · Frame #\(turn.frameIndex)", "\(turn.frameWidth)×\(turn.frameHeight) · 帧 #\(turn.frameIndex)"))
                .font(.caption2.monospaced())
                .foregroundStyle(.tertiary)

            Toggle(isOn: $store.showSpatialOverlay) {
                Label(l10n.text("Overlay", "动作标注"), systemImage: "scope")
                    .font(.caption)
            }
            .toggleStyle(.button)
            .controlSize(.small)
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 7)
        .background(.bar)
    }

    @ViewBuilder
    private func screenVideoContent(detail: LoadedTrajectoryDetail) -> some View {
        VStack(spacing: 0) {
            HStack {
                Label(l10n.text("Screen Video Replay", "屏幕视频流回放"), systemImage: "film")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)

                Spacer()

                Picker(l10n.text("Video Source", "视频源"), selection: $store.videoSourceKind) {
                    ForEach(TrajectoryStore.VideoSourceKind.allCases) { src in
                        Text(src.label).tag(src)
                    }
                }
                .pickerStyle(.segmented)
                .controlSize(.small)
                .frame(width: 280)
                .onChange(of: store.videoSourceKind) { _, _ in
                    store.refreshVideoPlayerSource()
                }
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 7)
            .background(.bar)

            Divider()

            if let player = store.videoPlayer {
                VideoPlayer(player: player)
                    .padding(12)
            } else {
                ContentUnavailableView(
                    l10n.text("No Recorded MP4 Video", "当前会话没有录制 MP4 视频"),
                    systemImage: "video.slash",
                    description: Text(l10n.text("cua_frames.mp4 is archived automatically when ffmpeg is installed.", "当会话包含屏幕抽帧且系统安装有 ffmpeg 时，自动生成 cua_frames.mp4。"))
                )
            }
        }
    }
}

// MARK: - 1:1 Vector Action Overlay

private struct SpatialOverlayCanvas: View {
    let turn: CuaTurnRecordItem
    let originX: CGFloat
    let originY: CGFloat
    let scale: CGFloat
    let drawW: CGFloat
    let drawH: CGFloat

    var body: some View {
        ZStack(alignment: .topLeading) {
            // Drag & Ink Vector Paths
            Canvas { ctx, _ in
                for path in turn.spatialPaths {
                    let p0 = CGPoint(
                        x: originX + CGFloat(path.fromX) * scale,
                        y: originY + CGFloat(path.fromY) * scale
                    )
                    let p1 = CGPoint(
                        x: originX + CGFloat(path.toX) * scale,
                        y: originY + CGFloat(path.toY) * scale
                    )
                    var line = Path()
                    line.move(to: p0)
                    line.addLine(to: p1)
                    let color: Color = path.isInk ? .pink : .orange
                    ctx.stroke(
                        line,
                        with: .color(color),
                        style: StrokeStyle(
                            lineWidth: path.isInk ? 3.0 : 2.2,
                            lineCap: .round,
                            dash: path.isInk ? [] : [6, 4]
                        )
                    )
                }
            }
            .allowsHitTesting(false)

            // Click / Move / Scroll Markers
            ForEach(turn.spatialMarkers) { marker in
                let px = originX + CGFloat(marker.x) * scale
                let py = originY + CGFloat(marker.y) * scale

                ZStack {
                    Circle()
                        .fill(marker.style.color.opacity(0.20))
                        .frame(width: 34, height: 34)

                    Circle()
                        .strokeBorder(marker.style.color, lineWidth: 2)
                        .frame(width: 22, height: 22)

                    Circle()
                        .fill(.white)
                        .frame(width: 5, height: 5)
                        .shadow(color: .black.opacity(0.5), radius: 2)

                    HStack(spacing: 4) {
                        Text("\(marker.stepOrder)")
                            .font(.caption2.weight(.bold).monospacedDigit())
                            .padding(.horizontal, 4.5)
                            .padding(.vertical, 1)
                            .background(.white.opacity(0.24), in: Capsule())

                        Text(marker.label)
                            .font(.caption2.weight(.semibold).monospacedDigit())
                    }
                    .foregroundStyle(.white)
                    .padding(.horizontal, 7)
                    .padding(.vertical, 3)
                    .background(marker.style.color.gradient, in: Capsule())
                    .shadow(color: .black.opacity(0.32), radius: 4, y: 2)
                    .offset(y: -26)
                }
                .position(x: px, y: py)
                .allowsHitTesting(false)
            }

            // Keystroke / LiveTyping HUD Pill at Bottom Center of Frame
            if !turn.keystrokeBadges.isEmpty {
                HStack(spacing: 6) {
                    Image(systemName: "keyboard")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.primary)
                    Text(turn.keystrokeBadges.joined(separator: "  ·  "))
                        .font(.caption.weight(.medium).monospaced())
                        .lineLimit(2)
                }
                .padding(.horizontal, 12)
                .padding(.vertical, 6)
                .background(.ultraThinMaterial, in: Capsule())
                .overlay(Capsule().strokeBorder(.white.opacity(0.22), lineWidth: 0.5))
                .shadow(color: .black.opacity(0.25), radius: 8, y: 3)
                .position(x: originX + drawW / 2.0, y: originY + drawH - 24)
                .allowsHitTesting(false)
            }
        }
    }
}

// MARK: - Center Bottom: Unified Chronological Timeline

private struct UnifiedTimelinePane: View {
    @ObservedObject var store: TrajectoryStore
    @ObservedObject private var l10n = AppLocalization.shared

    var body: some View {
        VStack(spacing: 0) {
            HStack {
                Label(l10n.text("Multimodal Execution Timeline", "跨模态执行时间轴"), systemImage: "timeline.selection")
                    .font(.subheadline.weight(.semibold))

                if let count = store.loadedDetail?.unifiedTimeline.count {
                    Text(l10n.text("\(count) events", "\(count) 条事件"))
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(.secondary)
                        .padding(.horizontal, 6)
                        .padding(.vertical, 2)
                        .background(.quaternary.opacity(0.6), in: Capsule())
                }

                Spacer()

                Picker(l10n.text("Filter", "过滤"), selection: $store.timelineFilter) {
                    ForEach(TrajectoryStore.TimelineCategoryFilter.allCases) { f in
                        Text(f.label).tag(f)
                    }
                }
                .labelsHidden()
                .pickerStyle(.segmented)
                .controlSize(.small)
                .frame(width: 265)
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 8)
            .background(.bar)

            Divider()

            if store.filteredTimeline.isEmpty {
                ContentUnavailableView(
                    l10n.text("No Timeline Events", "无时间轴事件"),
                    systemImage: "list.bullet.indent",
                    description: Text(l10n.text("No voice or visual action events match the current filter.", "该筛选条件下暂无语音或视觉动作事件。"))
                )
            } else {
                let baseMs = store.loadedDetail?.summary.startedUnixMs ?? 0
                List(
                    store.filteredTimeline,
                    selection: Binding(
                        get: { store.selectedTimelineEntryID },
                        set: { newID in
                            if let newID,
                               let found = store.filteredTimeline.first(where: { $0.id == newID }) {
                                store.selectTimelineEntry(found)
                            }
                        }
                    )
                ) { entry in
                    TimelineEntryRow(entry: entry, baseUnixMs: baseMs)
                        .tag(entry.id)
                }
                .listStyle(.inset(alternatesRowBackgrounds: true))
            }
        }
    }
}

private struct TimelineEntryRow: View {
    let entry: UnifiedTimelineEntry
    let baseUnixMs: UInt64
    @ObservedObject private var l10n = AppLocalization.shared

    private var relativeTimeText: String {
        guard entry.unixMs >= baseUnixMs, baseUnixMs > 0 else { return "+0.00s" }
        let deltaSec = Double(entry.unixMs - baseUnixMs) / 1000.0
        return String(format: "+%.2fs", deltaSec)
    }

    var body: some View {
        HStack(alignment: .center, spacing: 10) {
            Text(relativeTimeText)
                .font(.caption.monospacedDigit())
                .foregroundStyle(.secondary)
                .frame(width: 58, alignment: .trailing)

            switch entry {
            case .omni(let ev):
                Image(systemName: ev.kind.symbolName)
                    .symbolRenderingMode(.hierarchical)
                    .foregroundStyle(ev.kind.tintColor)
                    .frame(width: 20)

                VStack(alignment: .leading, spacing: 2) {
                    Text(ev.title)
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(ev.kind.tintColor)
                    Text(ev.detail)
                        .font(.subheadline)
                        .lineLimit(2)
                }

                Spacer()

                Text("Omni")
                    .font(.caption2.weight(.medium))
                    .foregroundStyle(.secondary)
                    .padding(.horizontal, 6)
                    .padding(.vertical, 2)
                    .background(.quaternary.opacity(0.6), in: Capsule())

            case .cua(let turn):
                Image(systemName: turn.hasIssue ? "exclamationmark.triangle.fill" : (turn.isPreempted ? "bolt.horizontal.circle.fill" : (turn.isRetried ? "arrow.clockwise.circle.fill" : "cursorarrow.click.2")))
                    .symbolRenderingMode(.hierarchical)
                    .foregroundStyle(turn.hasIssue ? .red : (turn.isPreempted || turn.isRetried ? .orange : .accentColor))
                    .frame(width: 20)

                VStack(alignment: .leading, spacing: 2) {
                    HStack(spacing: 6) {
                        Text(l10n.text("CUA Step \(turn.index + 1)", "CUA 第 \(turn.index + 1) 步"))
                            .font(.caption.weight(.semibold))
                        if turn.isVerification {
                            Text(l10n.text("Verify", "校验"))
                                .font(.caption2)
                                .foregroundStyle(.teal)
                        }
                        Text("·")
                            .foregroundStyle(.tertiary)
                        Text(turn.subgoal)
                            .font(.caption)
                            .foregroundStyle(.secondary)
                            .lineLimit(1)
                    }

                    Text(turn.parsedActions.map(\.rawLine).joined(separator: "  →  "))
                        .font(.caption.monospaced())
                        .foregroundStyle(.primary)
                        .lineLimit(1)
                }

                Spacer()

                if let tel = turn.telemetry {
                    Text(String(format: "TTFT %.0fms", tel.ttftMs))
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(.secondary)
                        .padding(.horizontal, 6)
                        .padding(.vertical, 2)
                        .background(.quaternary.opacity(0.6), in: Capsule())
                }

                Text(turn.isPreempted ? l10n.text("Preempted", "已抢占") : (turn.hasIssue ? l10n.text("Error", "异常") : (turn.isRetried ? l10n.text("Retried", "已重试") : l10n.text("Executed", "已执行"))))
                    .font(.caption2.weight(.medium))
                    .foregroundStyle(turn.hasIssue ? .red : (turn.isPreempted || turn.isRetried ? .orange : .green))
            }
        }
        .padding(.vertical, 3)
    }
}

// MARK: - Right Column: Native macOS Inspector

private struct TrajectoryInspectorColumn: View {
    @ObservedObject var store: TrajectoryStore
    @ObservedObject private var l10n = AppLocalization.shared

    var body: some View {
        VStack(spacing: 0) {
            Picker(l10n.text("Inspector", "检视器面板"), selection: $store.inspectorTab) {
                ForEach(TrajectoryStore.TrajectoryInspectorTab.allCases) { tab in
                    Text(tab.label).tag(tab)
                }
            }
            .labelsHidden()
            .pickerStyle(.segmented)
            .controlSize(.small)
            .padding(10)

            Divider()

            ScrollView {
                VStack(alignment: .leading, spacing: 14) {
                    if let detail = store.loadedDetail {
                        switch store.inspectorTab {
                        case .metrics:
                            metricsInspectorTab(detail: detail)
                        case .actions:
                            actionsInspectorTab(detail: detail)
                        case .prompt:
                            promptInspectorTab(detail: detail)
                        }
                    } else {
                        Text(l10n.text("No session selected", "未选择轨迹会话"))
                            .font(.callout)
                            .foregroundStyle(.secondary)
                            .frame(maxWidth: .infinity, alignment: .center)
                            .padding(.top, 40)
                    }
                }
                .padding(14)
            }
        }
    }

    @ViewBuilder
    private func metricsInspectorTab(detail: LoadedTrajectoryDetail) -> some View {
        if let turn = store.selectedCuaTurn, let tel = turn.telemetry {
            InspectorSectionCard(title: l10n.text("Step Inference Latency Breakdown", "当前步骤推理时延分解"), symbol: "gauge.with.dots.needle.33percent") {
                LatencyBreakdownBar(telemetry: tel)

                LazyVGrid(columns: [GridItem(.flexible()), GridItem(.flexible())], spacing: 8) {
                    MetricTile(title: l10n.text("TTFT", "首字延迟 TTFT"), value: String(format: "%.0f ms", tel.ttftMs), accent: .blue)
                    MetricTile(title: l10n.text("Total Latency", "流式总耗时"), value: String(format: "%.0f ms", tel.totalMs), accent: .teal)
                    MetricTile(title: l10n.text("KV Cache Hit", "KV Cache 命中"), value: String(format: "%.0f%%", tel.cacheHitRatio * 100), subtitle: "\(tel.cachedTokens)/\(tel.promptTokens)", accent: .green)
                    MetricTile(title: l10n.text("Output Tokens", "动作输出 Token"), value: "\(tel.completionTokens)", subtitle: l10n.text("Image \(tel.imageTokens) tok", "图像 \(tel.imageTokens) tok"), accent: .indigo)
                }
            }
        }

        InspectorSectionCard(title: l10n.text("Session Environment & Models", "会话环境与模型配置"), symbol: "cpu") {
            VStack(alignment: .leading, spacing: 7) {
                InspectorKeyValueRow(key: l10n.text("Session ID", "会话 ID"), value: detail.summary.sessionID, monospaced: true)
                // Only older recordings have a voice model.
                if !detail.summary.omniModel.isEmpty {
                    InspectorKeyValueRow(key: l10n.text("Voice Model", "语音模型"), value: detail.summary.omniModel, monospaced: true)
                }
                InspectorKeyValueRow(key: l10n.text("Visual Model", "视觉模型"), value: detail.summary.cuaModel.isEmpty ? "—" : detail.summary.cuaModel, monospaced: true)
                InspectorKeyValueRow(key: l10n.text("Reasoning", "推理档位"), value: detail.reasoningEffort, monospaced: true)
                InspectorKeyValueRow(key: l10n.text("Hotkeys", "系统热键"), value: detail.enabledHotkeys.isEmpty ? l10n.text("None", "无开启") : detail.enabledHotkeys.joined(separator: ", "), monospaced: true)
                InspectorKeyValueRow(key: l10n.text("Archive Size", "归档体积"), value: detail.summary.formattedBytes, monospaced: true)
            }
        }

        if !detail.contextText.isEmpty {
            InspectorSectionCard(title: l10n.text("Host Display Topology", "宿主显示器拓扑快照"), symbol: "display.2") {
                Text(detail.contextText)
                    .font(.caption.monospaced())
                    .foregroundStyle(.secondary)
                    .textSelection(.enabled)
            }
        }
    }

    @ViewBuilder
    private func actionsInspectorTab(detail: LoadedTrajectoryDetail) -> some View {
        if let turn = store.selectedCuaTurn {
            InspectorSectionCard(title: l10n.text("Visual Subgoal (Task #\(turn.taskID))", "视觉子目标 (Task #\(turn.taskID))"), symbol: "target") {
                Text(turn.subgoal)
                    .font(.callout)
                    .textSelection(.enabled)
            }

            InspectorSectionCard(title: l10n.text("Client Execution Receipt", "客户端执行回执"), symbol: "checkmark.shield") {
                HStack(spacing: 6) {
                    Image(systemName: turn.hasIssue ? "exclamationmark.triangle.fill" : (turn.isPreempted ? "bolt.horizontal.circle.fill" : (turn.isRetried ? "arrow.clockwise.circle.fill" : "checkmark.circle.fill")))
                        .foregroundStyle(turn.hasIssue ? .red : (turn.isPreempted || turn.isRetried ? .orange : .green))
                    Text(turn.executionOutcome.isEmpty || turn.isRetried ? turn.status : turn.executionOutcome)
                        .font(.caption.weight(.medium).monospaced())
                        .textSelection(.enabled)
                }

                if !turn.peerErrors.isEmpty {
                    Divider()
                    ForEach(turn.peerErrors, id: \.self) { err in
                        Text(err)
                            .font(.caption2.monospaced())
                            .foregroundStyle(.red)
                            .textSelection(.enabled)
                    }
                }
            }

            InspectorSectionCard(title: l10n.text("Parsed og Action Sequence", "解析的 og 动作序列"), symbol: "list.number") {
                VStack(alignment: .leading, spacing: 6) {
                    ForEach(turn.parsedActions) { cmd in
                        HStack(alignment: .firstTextBaseline, spacing: 8) {
                            Image(systemName: cmd.symbolName)
                                .foregroundStyle(.secondary)
                                .font(.caption)
                                .frame(width: 16)
                            VStack(alignment: .leading, spacing: 1) {
                                Text(cmd.summary)
                                    .font(.caption.weight(.medium))
                                Text(cmd.rawLine)
                                    .font(.caption2.monospaced())
                                    .foregroundStyle(.secondary)
                            }
                        }
                    }
                }

                Divider()

                HStack {
                    Text(l10n.text("Raw Streamed Output", "原始流式输出"))
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                    Spacer()
                    Button(l10n.text("Copy", "复制")) {
                        NSPasteboard.general.clearContents()
                        NSPasteboard.general.setString(turn.rawContent, forType: .string)
                    }
                    .buttonStyle(.bordered)
                    .controlSize(.mini)
                }

                Text(turn.rawContent)
                    .font(.caption.monospaced())
                    .padding(8)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(Color(nsColor: .textBackgroundColor), in: RoundedRectangle(cornerRadius: 6, style: .continuous))
                    .textSelection(.enabled)
            }
        } else {
            Text(l10n.text("No CUA actions recorded in this session", "当前会话无 CUA 动作记录"))
                .font(.callout)
                .foregroundStyle(.secondary)
        }
    }

    @ViewBuilder
    private func promptInspectorTab(detail: LoadedTrajectoryDetail) -> some View {
        if let omni = store.selectedOmniEvent {
            InspectorSectionCard(title: l10n.text("Raw Voice Realtime Event", "Omni Realtime 原始报文"), symbol: "waveform.badge.magnifyingglass") {
                HStack {
                    Text(omni.title)
                        .font(.caption.weight(.semibold))
                    Spacer()
                    Button(l10n.text("Copy JSON", "复制 JSON")) {
                        NSPasteboard.general.clearContents()
                        NSPasteboard.general.setString(omni.rawPrettyJSON, forType: .string)
                    }
                    .buttonStyle(.bordered)
                    .controlSize(.mini)
                }

                Text(omni.rawPrettyJSON)
                    .font(.caption2.monospaced())
                    .padding(8)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(Color(nsColor: .textBackgroundColor), in: RoundedRectangle(cornerRadius: 6, style: .continuous))
                    .textSelection(.enabled)
            }
        } else if let turn = store.selectedCuaTurn {
            InspectorSectionCard(title: l10n.text("CUA Request Context (\(turn.promptMessages.count) msgs)", "CUA 请求上下文 (\(turn.promptMessages.count) 条消息)"), symbol: "doc.text.magnifyingglass") {
                HStack {
                    Text(l10n.text("Video frame references deduplicated", "视频帧引用已自动去重"))
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                    Spacer()
                    Button(l10n.text("Copy Request JSON", "复制请求 JSON")) {
                        NSPasteboard.general.clearContents()
                        NSPasteboard.general.setString(turn.rawRequestPrettyJSON, forType: .string)
                    }
                    .buttonStyle(.bordered)
                    .controlSize(.mini)
                }

                ForEach(turn.promptMessages) { msg in
                    VStack(alignment: .leading, spacing: 4) {
                        HStack {
                            Text(msg.role.uppercased())
                                .font(.caption2.weight(.bold).monospaced())
                                .foregroundStyle(roleColor(msg.role))
                            Spacer()
                            if !msg.imageRefs.isEmpty {
                                Label(l10n.text("\(msg.imageRefs.count) frames", "\(msg.imageRefs.count) 帧"), systemImage: "photo")
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                            }
                        }

                        Text(msg.role == "system"
                             ? String(msg.textSummary.prefix(260)) + (msg.textSummary.count > 260 ? l10n.text(" … [System prompt collapsed; copy JSON for full text]", " … [System Prompt 已折叠，复制 JSON 查看全文]") : "")
                             : msg.textSummary)
                            .font(.caption2.monospaced())
                            .foregroundStyle(.primary)
                            .lineLimit(msg.role == "system" ? 6 : 14)
                            .textSelection(.enabled)

                        ForEach(msg.imageRefs, id: \.self) { ref in
                            Text(ref)
                                .font(.caption2.monospaced())
                                .foregroundStyle(.blue)
                                .lineLimit(1)
                                .truncationMode(.middle)
                        }
                    }
                    .padding(8)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(Color(nsColor: .textBackgroundColor), in: RoundedRectangle(cornerRadius: 6, style: .continuous))
                }
            }
        } else {
            Text(l10n.text("Select a timeline event or CUA step", "请选择时间轴中的事件或 CUA 步骤"))
                .font(.callout)
                .foregroundStyle(.secondary)
        }
    }

    private func roleColor(_ role: String) -> Color {
        switch role {
        case "system": return .purple
        case "user": return .blue
        case "assistant": return .green
        default: return .secondary
        }
    }
}

// MARK: - Reusable Apple HIG Inspector Components

private struct InspectorSectionCard<Content: View>: View {
    let title: String
    let symbol: String
    @ViewBuilder let content: Content

    var body: some View {
        VStack(alignment: .leading, spacing: 9) {
            Label(title, systemImage: symbol)
                .font(.caption.weight(.semibold))
                .foregroundStyle(.secondary)

            content
        }
        .padding(11)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(
            Color(nsColor: .controlBackgroundColor).opacity(0.65),
            in: RoundedRectangle(cornerRadius: 10, style: .continuous)
        )
        .overlay(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .strokeBorder(Color(nsColor: .separatorColor).opacity(0.45), lineWidth: 0.5)
        )
    }
}

private struct MetricTile: View {
    let title: String
    let value: String
    var subtitle: String? = nil
    let accent: Color

    var body: some View {
        VStack(alignment: .leading, spacing: 2) {
            Text(title)
                .font(.caption2)
                .foregroundStyle(.secondary)
            Text(value)
                .font(.system(.callout, design: .rounded).weight(.semibold).monospacedDigit())
                .foregroundStyle(accent)
            if let subtitle {
                Text(subtitle)
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.tertiary)
            }
        }
        .padding(8)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(accent.opacity(0.08), in: RoundedRectangle(cornerRadius: 8, style: .continuous))
    }
}

private struct InspectorKeyValueRow: View {
    let key: String
    let value: String
    var monospaced: Bool = false

    var body: some View {
        HStack(alignment: .firstTextBaseline) {
            Text(key)
                .font(.caption)
                .foregroundStyle(.secondary)
            Spacer(minLength: 8)
            Text(value)
                .font(monospaced ? .caption.monospaced() : .caption)
                .foregroundStyle(.primary)
                .multilineTextAlignment(.trailing)
                .lineLimit(2)
                .textSelection(.enabled)
        }
    }
}

private struct LatencyBreakdownBar: View {
    let telemetry: CuaTurnTelemetryItem
    @ObservedObject private var l10n = AppLocalization.shared

    var body: some View {
        let total = max(1.0, telemetry.totalMs)
        let ttftFrac = min(1.0, max(0.0, telemetry.ttftMs / total))
        let firstLineDelta = max(0.0, telemetry.firstLineMs - telemetry.ttftMs)
        let lineFrac = min(1.0 - ttftFrac, firstLineDelta / total)
        let tailFrac = max(0.0, 1.0 - ttftFrac - lineFrac)

        VStack(alignment: .leading, spacing: 6) {
            GeometryReader { geo in
                HStack(spacing: 1.5) {
                    Rectangle()
                        .fill(Color.blue.gradient)
                        .frame(width: max(4, geo.size.width * ttftFrac))
                    if lineFrac > 0.01 {
                        Rectangle()
                            .fill(Color.indigo.gradient)
                            .frame(width: max(3, geo.size.width * lineFrac))
                    }
                    if tailFrac > 0.01 {
                        Rectangle()
                            .fill(Color.teal.gradient)
                            .frame(maxWidth: .infinity)
                    }
                }
                .clipShape(Capsule())
            }
            .frame(height: 8)

            HStack(spacing: 10) {
                legendDot(color: .blue, text: String(format: "TTFT %.0fms", telemetry.ttftMs))
                legendDot(color: .indigo, text: String(format: l10n.text("1st line %.0fms", "首行 %.0fms"), telemetry.firstLineMs))
                legendDot(color: .teal, text: String(format: l10n.text("Total %.0fms", "总计 %.0fms"), telemetry.totalMs))
            }
        }
    }

    private func legendDot(color: Color, text: String) -> some View {
        HStack(spacing: 4) {
            Circle().fill(color).frame(width: 6, height: 6)
            Text(text)
                .font(.caption2.monospacedDigit())
                .foregroundStyle(.secondary)
        }
    }
}
