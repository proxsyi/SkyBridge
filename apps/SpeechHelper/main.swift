// Converts speech to text on this Mac. Input and output are described in
// agents/omni-deepseek-cascade/src/local_speech.rs, which decides when speech starts and ends.
import AVFoundation
import Foundation
import Speech

struct Frame: Sendable {
  let tag: UInt8
  let id: UInt32
  let audio: Data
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
func frames() -> AsyncStream<Frame> {
  let (stream, continuation) = AsyncStream.makeStream(of: Frame.self)
  Thread.detachNewThread {
    while let header = readExactly(9) {
      let bytes = [UInt8](header)
      let number = { (at: Int) in (0..<4).reduce(UInt32(0)) { $0 | UInt32(bytes[at + $1]) << (8 * $1) } }
      let length = Int(number(5))
      guard length <= 1 << 20, let audio = readExactly(length) else { break }
      continuation.yield(Frame(tag: bytes[0], id: number(1), audio: audio))
    }
    continuation.finish()
  }
  return stream
}

@available(macOS 26.0, *)
final class Utterance {
  let id: UInt32
  private let analyzer: SpeechAnalyzer
  private let input: AsyncStream<AnalyzerInput>.Continuation
  private let text: Task<String, Error>

  static let format = AVAudioFormat(
    commonFormat: .pcmFormatInt16, sampleRate: 16_000, channels: 1, interleaved: true)!

  static func transcriber(_ locale: Locale) -> SpeechTranscriber {
    SpeechTranscriber(
      locale: locale, transcriptionOptions: [], reportingOptions: [.volatileResults],
      attributeOptions: [])
  }

  init(id: UInt32, locale: Locale) async throws {
    self.id = id
    let transcriber = Self.transcriber(locale)
    analyzer = SpeechAnalyzer(
      modules: [transcriber],
      options: .init(priority: .userInitiated, modelRetention: .processLifetime))
    let (stream, continuation) = AsyncStream.makeStream(of: AnalyzerInput.self)
    input = continuation
    Output.shared.begin(id)
    text = Task {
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
      try Task.checkCancellation()
      return whole
    }
    try await analyzer.prepareToAnalyze(in: Self.format)
    try await analyzer.start(inputSequence: stream)
  }

  func append(_ audio: Data) {
    let count = audio.count / 2
    guard count > 0,
      let buffer = AVAudioPCMBuffer(
        pcmFormat: Self.format, frameCapacity: AVAudioFrameCount(count))
    else { return }
    buffer.frameLength = AVAudioFrameCount(count)
    audio.copyBytes(
      to: UnsafeMutableRawBufferPointer(start: buffer.int16ChannelData![0], count: count * 2))
    input.yield(AnalyzerInput(buffer: buffer))
  }

  func finish() async throws -> String {
    input.finish()
    try await analyzer.finalizeAndFinishThroughEndOfInput()
    return try await text.value
  }

  func discard() async {
    Output.shared.close()
    text.cancel()
    input.finish()
    await analyzer.cancelAndFinishNow()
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
  let module = Utterance.transcriber(locale)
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
    switch frame.tag {
    case UInt8(ascii: "a"):
      if current == nil { current = try await Utterance(id: frame.id, locale: locale) }
      current?.append(frame.audio)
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
