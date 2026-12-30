// Converts speech to text on this Mac. Input and output are described in
// agents/omni-deepseek-cascade/src/local_speech.rs, which decides when speech starts and ends.
import AVFoundation
import CoreAudio
import Foundation
import Speech

struct Frame: Sendable {
  let tag: UInt8
  let id: UInt32
  let audio: Data
  let blocked: Bool
}

// Query output activity only. No audio samples, application names or process IDs leave Core Audio.
@available(macOS 14.2, *)
func outputMayBeActive() -> Bool {
  let system = AudioObjectID(kAudioObjectSystemObject)
  var list = AudioObjectPropertyAddress(mSelector: kAudioHardwarePropertyProcessObjectList,
    mScope: kAudioObjectPropertyScopeGlobal, mElement: kAudioObjectPropertyElementMain)
  var size: UInt32 = 0
  let stride = MemoryLayout<AudioObjectID>.stride
  guard AudioObjectGetPropertyDataSize(system, &list, 0, nil, &size) == noErr,
        size > 0, size <= 65536, Int(size) % stride == 0 else { return true }
  var objects = [AudioObjectID](repeating: 0, count: Int(size) / stride)
  let status = objects.withUnsafeMutableBytes {
    AudioObjectGetPropertyData(system, &list, 0, nil, &size, $0.baseAddress!)
  }
  guard status == noErr, Int(size) == objects.count * stride else { return true }
  var output = AudioObjectPropertyAddress(mSelector: kAudioProcessPropertyIsRunningOutput,
    mScope: kAudioObjectPropertyScopeGlobal, mElement: kAudioObjectPropertyElementMain)
  for object in objects {
    var running: UInt32 = 0
    var bytes = UInt32(MemoryLayout<UInt32>.size)
    guard AudioObjectGetPropertyData(object, &output, 0, nil, &bytes, &running) == noErr,
          bytes == MemoryLayout<UInt32>.size, running == 0 else { return true }
  }
  return false
}


/// Writes one reply at a time. At most one preview waits, so a slow reader never builds a backlog.
final class Output: @unchecked Sendable {
  static let shared = Output()
  /// Far more than the longest allowed speech. A longer preview is skipped, never cut short.
  private static let maxPreviewBytes = 16 * 1024

  private let writer = DispatchQueue(label: "speech-replies", qos: .userInitiated)
  private let lock = NSLock()
  // Guarded by `lock`, which is never held while writing.
  private var open: UInt32?
  private var waiting: String?
  private var scheduled = false

  /// Allows previews for this speech only.
  func begin(_ id: UInt32) {
    lock.withLock {
      open = id
      waiting = nil
    }
  }

  /// Forgets the waiting preview and refuses later ones, even from a task that is still stopping.
  func close() {
    lock.withLock {
      open = nil
      waiting = nil
    }
  }

  /// Text that may still change. A newer preview replaces one that is not written yet.
  func preview(_ id: UInt32, _ text: String) {
    let start = lock.withLock { () -> Bool in
      guard open == id, text.utf8.count <= Self.maxPreviewBytes else { return false }
      waiting = text
      if scheduled { return false }
      scheduled = true
      return true
    }
    if start { writer.async { self.writePreview() } }
  }

  /// Returns once written, so nothing is lost when the process exits next.
  func commit(_ fields: [String: Any]) {
    close()
    writer.sync { write(fields) }
  }

  private func writePreview() {
    let next = lock.withLock { () -> [String: Any]? in
      scheduled = false
      guard let id = open, let text = waiting else { return nil }
      waiting = nil
      return ["id": Int(id), "preview": text]
    }
    if let next { write(next) }
  }

  private func write(_ fields: [String: Any]) {
    guard var line = try? JSONSerialization.data(withJSONObject: fields) else { return }
    line.append(0x0A)
    FileHandle.standardOutput.write(line)
  }
}

func reply(_ fields: [String: Any]) {
  Output.shared.commit(fields)
}

func fail(_ message: String) -> Never {
  reply(["error": message])
  exit(1)
}

func readExactly(_ count: Int) -> Data? {
  var data = Data(count: count)
  let read = data.withUnsafeMutableBytes { count == 0 ? 0 : fread($0.baseAddress, 1, count, stdin) }
  return read == count ? data : nil
}

/// Reads on its own thread so audio is never held up by recognition.
@available(macOS 26.0, *)
func frames() -> AsyncStream<Frame> {
  let (stream, continuation) = AsyncStream.makeStream(of: Frame.self, bufferingPolicy: .bufferingOldest(512))
  let guardPlayback = ProcessInfo.processInfo.environment["SKY_BRIDGE_PLAYBACK_GUARD"] == "1"
  Thread.detachNewThread {
    var blockedID: UInt32?
    while let header = readExactly(9) {
      let bytes = [UInt8](header)
      let number = { (at: Int) in (0..<4).reduce(UInt32(0)) { $0 | UInt32(bytes[at + $1]) << (8 * $1) } }
      let length = Int(number(5))
      guard length <= 1 << 20, let audio = readExactly(length) else { break }
      // Sample at ingress, not after a potentially slow recognition pass. A single
      // overlap retires the whole utterance, including any later quiet suffix.
      let id = number(1)
      if blockedID != id { blockedID = guardPlayback && outputMayBeActive() ? id : nil }
      let frame = Frame(tag: bytes[0], id: id, audio: blockedID == id ? Data() : audio, blocked: blockedID == id)
      // Never splice speech across a dropped frame while a final is being analyzed.
      guard case .enqueued = continuation.yield(frame) else { fail("speech input backlog") }
    }
    continuation.finish()
  }
  return stream
}

enum SpeechFailure: LocalizedError {
  case noBuffer

  var errorDescription: String? {
    switch self {
    case .noBuffer: "could not prepare speech audio"
    }
  }
}

/// Shows previews while speech arrives. Long utterances use the streaming analyzer’s final segments.
@available(macOS 26.0, *)
final class Utterance {
  /// 3000 frames of speech and 15 from before it, each 20 ms of 16 kHz mono Int16.
  private static let maxAudioBytes = (3000 + 15) * 320 * 2

  let id: UInt32
  private let locale: Locale
  // Held in memory only, and freed with this utterance.
  private var audio = Data()
  private var streamingOnly = false
  private let analyzer: SpeechAnalyzer
  private let input: AsyncStream<AnalyzerInput>.Continuation
  private let previews: Task<String, Error>

  static let format = AVAudioFormat(
    commonFormat: .pcmFormatInt16, sampleRate: 16_000, channels: 1, interleaved: true)!

  static func transcriber(_ locale: Locale, previews: Bool) -> SpeechTranscriber {
    SpeechTranscriber(
      locale: locale, transcriptionOptions: [],
      reportingOptions: previews ? [.volatileResults] : [], attributeOptions: [])
  }

  init(id: UInt32, locale: Locale) async throws {
    self.id = id
    self.locale = locale
    let transcriber = Self.transcriber(locale, previews: true)
    analyzer = SpeechAnalyzer(
      modules: [transcriber],
      options: .init(priority: .userInitiated, modelRetention: .processLifetime))
    let (stream, continuation) = AsyncStream.makeStream(of: AnalyzerInput.self)
    input = continuation
    Output.shared.begin(id)
    previews = Task {
      var whole = ""
      var shown = ""
      for try await result in transcriber.results {
        try Task.checkCancellation()
        let part = String(result.text.characters)
        // Only final segments are kept. Any other text is replaced by the next result.
        if result.isFinal { whole += part }
        let preview = result.isFinal ? whole : whole + part
        if preview != shown {
          shown = preview
          Output.shared.preview(id, preview)
        }
      }
      return whole
    }
    try await analyzer.prepareToAnalyze(in: Self.format)
    try await analyzer.start(inputSequence: stream)
  }

  /// Bound the second-pass buffer without truncating the live recognition stream.
  func append(_ frame: Data) throws {
    let samples = frame.prefix(frame.count / 2 * 2)
    guard !samples.isEmpty else { return }
    if !streamingOnly {
      if samples.count <= Self.maxAudioBytes - audio.count {
        audio.append(samples)
      } else {
        streamingOnly = true
        audio = Data()
      }
    }
    input.yield(try Self.analyzerInput(samples))
  }

  func finish() async throws -> String {
    if streamingOnly {
      Output.shared.close()
      input.finish()
      try await analyzer.finalizeAndFinishThroughEndOfInput()
      return try await previews.value
    }
    await discard()
    return audio.isEmpty ? "" : try await Self.secondPass(audio, locale)
  }

  func discard() async {
    Output.shared.close()
    previews.cancel()
    input.finish()
    await analyzer.cancelAndFinishNow()
  }

  private static func analyzerInput(_ samples: Data) throws -> AnalyzerInput {
    let count = samples.count / 2
    guard
      let buffer = AVAudioPCMBuffer(
        pcmFormat: format, frameCapacity: AVAudioFrameCount(count))
    else { throw SpeechFailure.noBuffer }
    buffer.frameLength = AVAudioFrameCount(count)
    samples.copyBytes(
      to: UnsafeMutableRawBufferPointer(start: buffer.int16ChannelData![0], count: count * 2))
    return AnalyzerInput(buffer: buffer)
  }

  /// Hears all the audio at once with a new analyzer. Any error is thrown, never replaced by a guess.
  private static func secondPass(_ audio: Data, _ locale: Locale) async throws -> String {
    let whole = try analyzerInput(audio)
    let transcriber = Self.transcriber(locale, previews: false)
    let analyzer = SpeechAnalyzer(
      modules: [transcriber],
      options: .init(priority: .userInitiated, modelRetention: .processLifetime))
    let (stream, continuation) = AsyncStream.makeStream(of: AnalyzerInput.self)
    continuation.yield(whole)
    continuation.finish()
    let text = Task {
      var heard = ""
      for try await result in transcriber.results where result.isFinal {
        heard += String(result.text.characters)
      }
      try Task.checkCancellation()
      return heard
    }
    defer { text.cancel() }
    try await analyzer.prepareToAnalyze(in: format)
    try await analyzer.start(inputSequence: stream)
    try await analyzer.finalizeAndFinishThroughEndOfInput()
    return try await text.value
  }
}

@available(macOS 26.0, *)
func run() async throws {
  let wanted = ProcessInfo.processInfo.environment["SKY_BRIDGE_SPEECH_LOCALE"]
  let requested = wanted.map { Locale(identifier: $0) } ?? Locale.current
  guard let locale = await SpeechTranscriber.supportedLocale(equivalentTo: requested) else {
    fail("on-device speech does not support \(requested.identifier)")
  }
  let incoming = frames()
  let module = Utterance.transcriber(locale, previews: true)
  if let request = try await AssetInventory.assetInstallationRequest(supporting: [module]) {
    try await request.downloadAndInstall()
  }
  // Loads the model before the first instruction.
  await (try Utterance(id: 0, locale: locale)).discard()
  reply(["ready": true])

  var current: Utterance?
  for await frame in incoming {
    if let old = current, old.id != frame.id {
      await old.discard()
      current = nil
    }
    if frame.blocked {
      await current?.discard()
      current = nil
      // Not an empty final: nothing was recognized on purpose, so the helper is not at fault.
      if frame.tag == UInt8(ascii: "e") { reply(["id": Int(frame.id), "blocked": true]) }
      continue
    }
    switch frame.tag {
    case UInt8(ascii: "a"):
      if current == nil { current = try await Utterance(id: frame.id, locale: locale) }
      try current?.append(frame.audio)
    case UInt8(ascii: "e"):
      let text = try await current?.finish() ?? ""
      current = nil
      reply(["id": Int(frame.id), "text": text])
    default:
      await current?.discard()
      current = nil
    }
  }
}

if #available(macOS 26.0, *) {
  do { try await run() } catch { fail(error.localizedDescription) }
} else {
  fail("on-device speech needs macOS 26 or later")
}
