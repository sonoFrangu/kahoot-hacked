import { WebSocket as NodeWebSocket } from "ws"
import { Emitter } from "../util/emitter.js"
import type { OutMessage, RawMessage } from "./raw.js"

/**
 * Minimal surface we need from a WebSocket instance (the subset shared by the
 * `ws` package and any fake used in tests). Kept separate from `WebSocket`
 * itself so tests can supply a lightweight stand-in.
 */
export interface WireSocket {
  readyState: number
  send(data: string): void
  close(code?: number, reason?: string): void
  on(event: "open", listener: () => void): void
  on(event: "message", listener: (data: unknown) => void): void
  on(event: "close", listener: (code?: number, reason?: unknown) => void): void
  on(event: "error", listener: (err: unknown) => void): void
}

export type WebSocketFactory = (url: string, headers: Record<string, string>) => WireSocket

export type JoinErrorCode = "not_found" | "duplicate_name" | "locked" | "unknown"

export type SendResult = { ok: true } | { ok: false; reason: "not connected" | "send failed"; detail?: string }

export class JoinError extends Error {
  constructor(
    readonly code: JoinErrorCode,
    message: string,
  ) {
    super(message)
    this.name = "JoinError"
  }
}

export interface KahootClientOptions {
  /** Display name used to log in once the handshake/subscribe dance is done. */
  nick: string
  /** Optional debug sink for every frame that crosses the socket, in order. Receives `in`/`out` plus the raw text. */
  tapFrame?: (direction: "in" | "out", text: string) => void
  /** Injectable WebSocket constructor, defaults to the `ws` package wrapped with an Origin header. */
  wsFactory?: WebSocketFactory
  /** Injectable fetch, defaults to the global fetch. Overridable in tests. */
  fetchImpl?: typeof fetch
  /** Injectable clock, defaults to Date.now. Overridable in tests. */
  now?: () => number
  /** Injectable jitter source in [0, 1), defaults to Math.random. Overridable in tests. */
  random?: () => number
  /** Connection timeout, in ms. Defaults to 15000 as required by the protocol spec. */
  connectTimeoutMs?: number
  /** Keep-alive ping interval, in ms. Defaults to 20000. */
  keepAliveMs?: number
  /** Base backoff delay for reconnects, in ms. Defaults to 500. */
  reconnectBaseMs?: number
  /** Maximum reconnect attempts before giving up. Defaults to 3. */
  maxReconnectAttempts?: number
}

export interface KahootClientEvents {
  message: RawMessage
  joined: Record<string, never>
  /** The server refused the login after it had been sent. */
  loginFailed: { code: JoinErrorCode; message: string }
  closed: { reason: string; retrying: boolean }
  sendFailed: { channel: string; reason: string; detail?: string }
  [key: string]: unknown
}

const HANDSHAKE_CHANNEL = "/meta/handshake"
const SUBSCRIBE_CHANNEL = "/meta/subscribe"
const CONNECT_CHANNEL = "/meta/connect"
const CONTROLLER_CHANNEL = "/service/controller"

const SOCKET_OPEN = 1
const MAX_PENDING_ACKS = 100

// Matches e.g. "Game is locked", "GAME_FULL", "session closed".
const GAME_LOCKED_RE = /\b(game|session)[\s_-]*(is[\s_-]+|has[\s_-]+been[\s_-]+)?(locked|closed|full)(?![a-z])/i

interface PendingAck {
  channel: string
  ack: boolean | undefined
  lag: number
}

// The challenge's legacy form (kahoot.js) is a bare expression/IIFE that
// directly returns the solved token when evaluated with this prelude.
const LEGACY_CHALLENGE_PRELUDE =
  'var _ = { replace: function() { var args = arguments; var str = arguments[0]; return str.replace(args[1], args[2]); } }; ' +
  "var log = function(){}; " +
  "return "

// Matches `decode.call(this, '<cipher>')` (or any identifier in place of
// `decode`, and single or double quotes around the cipher literal), which is
// how the live kahoot.it challenge invokes its own decoder function.
const DECODE_CALL_RE = /(\w+)\s*\.\s*call\s*\(\s*this\s*,\s*(['"])([\s\S]*?)\2\s*\)/

// Shared prelude for the modern sandbox: lodash's `_.replace` and a muted
// `console`, both referenced by real challenges.
const MODERN_SANDBOX_PRELUDE =
  'var _ = { replace: function(s, re, fn) { return s.replace(re, fn); } }; ' +
  "var console = { log: function(){}, warn: function(){}, error: function(){}, info: function(){}, debug: function(){} }; "

/**
 * Independent CometD client for Kahoot's `/cometd/<pin>/<token>` WebSocket
 * endpoint. Does not depend on the kahoot.js library; it only reuses the
 * protocol knowledge documented in kahoot.js's source (WSHandler.js, token.js,
 * consts.js) as a reference for wire-format compatibility.
 */
export class KahootClient extends Emitter<KahootClientEvents> {
  private readonly nick: string
  private readonly tapFrame?: (direction: "in" | "out", text: string) => void
  private readonly wsFactory: WebSocketFactory
  private readonly fetchImpl: typeof fetch
  private readonly now: () => number
  private readonly random: () => number
  private readonly connectTimeoutMs: number
  private readonly keepAliveMs: number
  private readonly reconnectBaseMs: number
  private readonly maxReconnectAttempts: number

  private ws: WireSocket | null = null
  private pin = ""
  private clientId: string | null = null
  private msgId = 0
  private serverOffsetMs = 0
  private closedByUser = false
  private reconnectAttempts = 0
  private keepAliveTimer: ReturnType<typeof setInterval> | null = null
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null
  private abortConnect: ((failure: string | JoinError) => void) | null = null
  private pendingAcks: PendingAck[] = []

  constructor(options: KahootClientOptions) {
    super()
    this.nick = options.nick
    this.tapFrame = options.tapFrame
    this.wsFactory = options.wsFactory ?? defaultWsFactory
    this.fetchImpl = options.fetchImpl ?? fetch
    this.now = options.now ?? (() => Date.now())
    this.random = options.random ?? Math.random
    this.connectTimeoutMs = options.connectTimeoutMs ?? 15000
    this.keepAliveMs = options.keepAliveMs ?? 20000
    this.reconnectBaseMs = options.reconnectBaseMs ?? 500
    this.maxReconnectAttempts = options.maxReconnectAttempts ?? 3
  }

  /** The server clock estimated from CometD `ext.timesync` frames. */
  estimatedServerNow(): number {
    return this.now() + this.serverOffsetMs
  }

  /** The clientId assigned by the server during handshake, if connected. */
  getClientId(): string | null {
    return this.clientId
  }

  async connect(pin: string): Promise<void> {
    this.pin = pin
    this.closedByUser = false
    this.reconnectAttempts = 0
    await this.openSocket()
  }

  /** Sends a raw CometD message, filling in `clientId` and an `id` when missing. Never throws. */
  send(message: OutMessage): SendResult {
    const ws = this.ws
    if (!ws || ws.readyState !== SOCKET_OPEN) return { ok: false, reason: "not connected" }
    try {
      const packet: OutMessage = {
        ...message,
        clientId: message.clientId ?? this.clientId ?? undefined,
        id: message.id ?? String(++this.msgId),
      }
      const frame = JSON.stringify([packet])
      ws.send(frame)
      this.tapFrame?.("out", frame)
      return { ok: true }
    } catch (err) {
      const reason = ws.readyState === SOCKET_OPEN ? "send failed" : "not connected"
      return { ok: false, reason, detail: String(err) }
    }
  }

  /** Submits an answer on `/service/controller` with message id 6 (ANSWER_SELECTED). */
  answer(choice: number | number[] | string): SendResult {
    return this.send({
      channel: CONTROLLER_CHANNEL,
      data: {
        content: JSON.stringify({
          choice,
          meta: {
            lag: 30,
            device: { userAgent: "KahootPilot", screen: { width: 1920, height: 1050 } },
          },
        }),
        gameid: this.pin,
        host: "kahoot.it",
        id: 6,
        type: "message",
      },
    })
  }

  close(): void {
    this.closedByUser = true
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer)
    this.reconnectTimer = null
    this.flushAcks()
    this.abortConnect?.("closed by client")
    this.dropSocket(1000, "client closed")
  }

  private async openSocket(): Promise<void> {
    const token = await resolveToken(this.pin, this.fetchImpl)
    if (this.closedByUser) throw new JoinError("unknown", "KahootClient: closed by client")
    await this.dialSocket(`wss://kahoot.it/cometd/${this.pin}/${token}`)
  }

  /** Opens the socket and settles once logged in; every socket-level failure becomes a `JoinError`. */
  private dialSocket(url: string): Promise<void> {
    return new Promise((resolve, reject) => {
      let settled = false
      const finish = (failure?: string | JoinError) => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        off()
        this.abortConnect = null
        if (failure === undefined) {
          resolve()
          return
        }
        this.dropSocket()
        reject(failure instanceof JoinError ? failure : new JoinError("unknown", `KahootClient: ${failure}`))
      }
      const timer = setTimeout(
        () => finish(`connection timed out after ${this.connectTimeoutMs}ms`),
        this.connectTimeoutMs,
      )
      const off = this.on("joined", () => finish())
      // abortConnect both rejects a pending connect() and fires once the
      // connection is live, so the same hook serves login refusals.
      this.abortConnect = finish

      let ws: WireSocket
      try {
        ws = this.wsFactory(url, { Origin: "https://kahoot.it" })
      } catch (err) {
        finish(String(err))
        return
      }
      this.ws = ws
      // Events from a socket we already let go of (buffered frames, late close) are ignored.
      ws.on("open", () => {
        if (ws === this.ws) this.handleOpen()
      })
      ws.on("message", (data) => this.handleFrame(ws, data))
      ws.on("close", () => {
        if (ws !== this.ws) return
        if (settled) this.handleSocketClosed("Lost Connection")
        else finish("connection closed before join")
      })
      ws.on("error", (err) => finish(`socket error: ${String(err)}`))
    })
  }

  /** Send for the client's own traffic: a failure is reported, and aborts a pending `connect()`. */
  private sendProtocol(message: OutMessage): void {
    const result = this.send(message)
    if (result.ok) return
    this.emit("sendFailed", { channel: message.channel, reason: result.reason, detail: result.detail })
    this.abortConnect?.(new JoinError("unknown", `could not send on ${message.channel}: ${result.detail ?? result.reason}`))
  }

  private handleOpen(): void {
    this.sendProtocol({
      channel: HANDSHAKE_CHANNEL,
      advice: { interval: 0, timeout: 60000 },
      ext: {
        ack: true,
        timesync: { l: 0, o: 0, tc: this.now() },
        id: "1",
        minimumVersion: "1.0",
        supportedConnectionTypes: ["websocket", "long-polling"],
        version: "1.0",
      },
    })
    this.startKeepAlive()
  }

  private handleFrame(ws: WireSocket, data: unknown): void {
    const text = typeof data === "string" ? data : toUtf8(data)
    this.tapFrame?.("in", text)
    let parsed: unknown
    try {
      parsed = JSON.parse(text)
    } catch {
      return
    }
    // CometD may batch several messages in a single frame: handle each on its own.
    const elements = Array.isArray(parsed) ? parsed : [parsed]
    for (const element of elements) {
      if (ws !== this.ws) return
      if (element !== null && typeof element === "object") {
        this.handleElement(element as RawMessage)
      }
    }
  }

  private handleElement(msg: RawMessage): void {
    if (msg.channel === HANDSHAKE_CHANNEL && typeof msg.clientId === "string") {
      this.clientId = msg.clientId
      const ack = this.buildAck(msg, SUBSCRIBE_CHANNEL)
      if (ack.ext) ack.ext.ack = undefined
      ack.subscription = "/service/controller"
      this.sendProtocol(ack)
    } else if (msg.channel === SUBSCRIBE_CHANNEL) {
      if (msg.subscription === "/service/controller" && msg.successful === true) {
        const playerSubscribe = this.buildAck(msg, SUBSCRIBE_CHANNEL)
        playerSubscribe.subscription = "/service/player"
        this.sendProtocol(playerSubscribe)

        const connectPacket = this.buildAck(msg, CONNECT_CHANNEL)
        connectPacket.connectionType = "websocket"
        connectPacket.advice = { timeout: 0 }
        this.sendProtocol(connectPacket)

        const statusSubscribe = this.buildAck(msg, SUBSCRIBE_CHANNEL)
        statusSubscribe.subscription = "/service/status"
        this.sendProtocol(statusSubscribe)

        this.login()
      }
    } else if (msg.data) {
      if (msg.data.type === "loginResponse") this.handleLoginResponse(msg.data)
    }

    this.acknowledge(msg)
    this.emit("message", msg)
  }

  private login(): void {
    this.sendProtocol({
      channel: CONTROLLER_CHANNEL,
      data: {
        gameid: this.pin,
        host: "kahoot.it",
        name: this.nick,
        type: "login",
        // The live server expects the device block inside `content`; without it
        // some builds answer with a bare, unparsable login failure.
        content: JSON.stringify({
          device: { userAgent: "KahootPilot", screen: { width: 1920, height: 1080 } },
        }),
      },
    })
  }

  /**
   * Classifies a refused login. A duplicate name is recoverable (the caller may
   * retry with another nick) and keeps the socket; every other refusal ends the
   * session, since the server has already torn its side down.
   */
  private handleLoginResponse(data: Record<string, unknown>): void {
    const error = typeof data.error === "string" ? data.error : ""
    if (!error) {
      this.reconnectAttempts = 0
      this.emit("joined", {})
      return
    }
    const description = typeof data.description === "string" ? data.description : ""
    const duplicate = /duplicate/i.test(description)
    const code: JoinErrorCode = duplicate
      ? "duplicate_name"
      : error === "NotFoundError"
        ? "not_found"
        : error === "GameFullError"
          ? "locked"
          : "unknown"
    const failure = new JoinError(code, `Login refused: ${description || error}`)
    if (this.abortConnect) {
      // Still inside connect(): rejecting tears the socket down for us.
      this.abortConnect(failure)
      return
    }
    // Rejoin after an already-established connection: the socket is dead weight
    // once a non-duplicate login is refused, so drop it and let the game retry.
    this.dropSocket()
    this.emit("loginFailed", { code, message: failure.message })
  }

  /**
   * `/meta/connect` replies are always acked, right away. Other ext-tagged
   * frames can arrive in floods, so their acks wait for the keep-alive.
   */
  private acknowledge(msg: RawMessage): void {
    const { channel } = msg
    if (channel === CONNECT_CHANNEL) {
      this.sendProtocol({ ...this.buildAck(msg, channel), connectionType: "websocket" })
    } else if (msg.ext && typeof channel === "string" && channel !== SUBSCRIBE_CHANNEL && channel !== HANDSHAKE_CHANNEL) {
      this.pendingAcks.push({ channel, ack: msg.ext.ack, lag: this.sampleClock(msg) })
      if (this.pendingAcks.length > MAX_PENDING_ACKS) this.pendingAcks.shift()
    }
  }

  private flushAcks(): void {
    for (const pending of this.pendingAcks.splice(0)) this.sendProtocol(this.ackPacket(pending))
  }

  private buildAck(original: RawMessage, channel: string): OutMessage {
    return this.ackPacket({ channel, ack: original.ext?.ack, lag: this.sampleClock(original) })
  }

  /** Mirrors WSHandler.js's getPacket(): updates the server offset from a timesync sample, if any. */
  private sampleClock(original: RawMessage): number {
    const timesync = original.ext?.timesync
    const tc = timesync?.tc ?? this.now()
    const p = timesync?.p ?? 0
    const ts = timesync?.ts
    const l = (this.now() - tc - p) / 2
    if (typeof ts === "number") {
      this.serverOffsetMs = ts - tc - l
    }
    return l
  }

  private ackPacket({ channel, ack, lag }: PendingAck): OutMessage {
    return {
      channel,
      clientId: this.clientId ?? undefined,
      ext: { ack, timesync: { l: lag, o: this.serverOffsetMs, tc: this.now() } },
    }
  }

  private startKeepAlive(): void {
    this.stopKeepAlive()
    this.keepAliveTimer = setInterval(() => {
      if (!this.clientId) return
      this.flushAcks()
      this.sendProtocol({ channel: CONNECT_CHANNEL, connectionType: "websocket" })
    }, this.keepAliveMs)
  }

  private stopKeepAlive(): void {
    if (this.keepAliveTimer) clearInterval(this.keepAliveTimer)
    this.keepAliveTimer = null
  }

  /** Forgets the current socket and everything tied to its CometD session. */
  private dropSocket(code?: number, reason?: string): void {
    const ws = this.ws
    this.ws = null
    this.clientId = null
    this.pendingAcks = []
    this.stopKeepAlive()
    try {
      ws?.close(code, reason)
    } catch {
      // socket may already be closed
    }
  }

  private handleSocketClosed(reason: string): void {
    if (this.closedByUser) return
    this.dropSocket()
    const willRetry = this.reconnectAttempts < this.maxReconnectAttempts
    this.emit("closed", { reason, retrying: willRetry })
    if (!willRetry) return
    this.scheduleReconnect()
  }

  private scheduleReconnect(): void {
    const attempt = this.reconnectAttempts
    this.reconnectAttempts += 1
    const backoff = this.reconnectBaseMs * 2 ** attempt
    const jitter = this.random() * this.reconnectBaseMs
    this.reconnectTimer = setTimeout(() => {
      // A failed attempt has no socket left to report it: keep retrying or give up here.
      this.openSocket().catch(() => this.handleSocketClosed("network"))
    }, backoff + jitter)
  }
}

function defaultWsFactory(url: string, headers: Record<string, string>): WireSocket {
  return new NodeWebSocket(url, { headers }) as unknown as WireSocket
}

function toUtf8(data: unknown): string {
  if (typeof data === "string") return data
  if (data instanceof ArrayBuffer) return Buffer.from(data).toString("utf8")
  if (Array.isArray(data)) return Buffer.concat(data.map((d) => Buffer.from(d as Uint8Array))).toString("utf8")
  if (data && typeof data === "object" && "toString" in data) return String(data)
  return ""
}

/** Fetches and derives the session token for `pin`. Every failure is a `JoinError`. */
export async function resolveToken(pin: string, fetchImpl: typeof fetch): Promise<string> {
  const res = await requestSession(pin, fetchImpl)
  if (!res.ok) throw await statusError(pin, res)

  const headerToken = res.headers.get("x-kahoot-session-token")
  if (!headerToken) throw new JoinError("unknown", "Missing x-kahoot-session-token header")

  const challenge = await readChallenge(res)
  return xorTokens(decodeBase64(headerToken), solveChallenge(challenge))
}

async function requestSession(pin: string, fetchImpl: typeof fetch): Promise<Response> {
  const url = `https://kahoot.it/reserve/session/${encodeURIComponent(pin)}/?${Date.now()}`
  try {
    return await fetchImpl(url, {
      headers: {
        "user-agent": "Mozilla/5.0 (KahootPilot)",
        referer: "https://kahoot.it/",
        "accept-language": "en-US,en;q=0.8",
        accept: "*/*",
      },
    })
  } catch (err) {
    throw new JoinError("unknown", `Token request failed: ${String(err)}`)
  }
}

async function statusError(pin: string, res: Response): Promise<JoinError> {
  if (res.status === 404) return new JoinError("not_found", `No game with PIN ${pin}`)
  if (res.status === 403 || res.status === 410) {
    // These statuses also come from firewalls and the like: only the body tells a locked game apart.
    const body = await res.text().catch(() => "")
    if (GAME_LOCKED_RE.test(body)) return new JoinError("locked", `Game ${pin} is locked, closed or full`)
  }
  return new JoinError("unknown", `Token request failed with status ${res.status}`)
}

async function readChallenge(res: Response): Promise<string> {
  let body: unknown
  try {
    body = await res.json()
  } catch (err) {
    throw new JoinError("unknown", `Could not parse token response body: ${String(err)}`)
  }
  const challenge = body !== null && typeof body === "object" ? (body as { challenge?: unknown }).challenge : null
  if (typeof challenge !== "string" || !challenge.trim()) {
    throw new JoinError("unknown", "Missing challenge in token response")
  }
  return challenge
}

function decodeBase64(b64: string): string {
  return Buffer.from(b64, "base64").toString("ascii")
}

/**
 * Evaluates the server-provided challenge to derive the second half of the
 * session token. Two shapes are supported, both sandboxed with `new Function`
 * and wrapped in try/catch so a malformed/updated challenge never crashes
 * the caller:
 *  - the modern, real-world kahoot.it form: a `decode.call(this, '<cipher>')`
 *    invocation (any identifier, either quote style) followed by the
 *    `decode` function declaration itself, which references `this.angular`
 *    (observed: `isArray`, `isDate`), a muted `console`, and lodash's
 *    `_.replace`. Spaces/tabs are frequently scattered through member
 *    access (`this . angular. isDate`), so whitespace is normalized first;
 *  - the legacy kahoot.js form, a bare expression/IIFE returning the token
 *    directly once evaluated with its small `_`/`log` prelude.
 */
export function solveChallenge(challenge: string): string {
  const sanitized = challenge.replace(/[\t\u00a0]+/g, " ")

  try {
    return solveModernChallenge(sanitized)
  } catch {
    // Fall through to the legacy direct-eval form below.
  }

  try {
    const solver = new Function(LEGACY_CHALLENGE_PRELUDE + sanitized)
    const result: unknown = solver.call({})
    if (result === undefined || result === null) throw new Error("challenge produced no usable result")
    return String(result)
  } catch (err) {
    throw new JoinError("unknown", `Could not solve token challenge: ${String(err)}`)
  }
}

/**
 * Builds the sandbox object exposed as `this` while a challenge runs. Real
 * challenges probe a handful of AngularJS-style type predicates (observed:
 * `isArray`, `isDate`) before taking their decoding branch, so the sandbox
 * offers the full common set rather than guessing which one a given
 * challenge will call.
 */
function createChallengeSandbox(): Record<string, unknown> {
  return {
    angular: {
      isArray: Array.isArray,
      isDate: (v: unknown) => v instanceof Date,
      isFunction: (v: unknown) => typeof v === "function",
      isObject: (v: unknown) => v !== null && typeof v === "object",
      isString: (v: unknown) => typeof v === "string",
      isNumber: (v: unknown) => typeof v === "number" && !Number.isNaN(v),
      isUndefined: (v: unknown) => typeof v === "undefined",
    },
  }
}

/**
 * Solves the modern `decode.call(this, '<cipher>')` challenge shape: runs the
 * sanitized challenge body to pick up the `decode` declaration (or whatever
 * name it uses), then calls it with the cipher literal extracted straight
 * from the `.call(this, ...)` invocation, exactly as the challenge itself
 * does.
 */
function solveModernChallenge(sanitized: string): string {
  const call = sanitized.match(DECODE_CALL_RE)
  if (!call) throw new Error("challenge has no <fn>.call(this, '<cipher>') invocation")
  const [, fnName, , cipher] = call

  const sandbox = createChallengeSandbox()
  const code = `${MODERN_SANDBOX_PRELUDE}${sanitized}\n;return typeof ${fnName} === "function" ? ${fnName} : undefined;`
  const runner = new Function(code)
  const decodeFn = runner.call(sandbox)
  if (typeof decodeFn !== "function") throw new Error(`challenge did not declare a '${fnName}' function`)

  const result: unknown = decodeFn.call(sandbox, cipher)
  if (result === undefined || result === null) throw new Error("challenge produced no usable result")
  return String(result)
}

function xorTokens(headerToken: string, challengeToken: string): string {
  if (challengeToken.length === 0) throw new JoinError("unknown", "Empty challenge token")
  let token = ""
  for (let i = 0; i < headerToken.length; i++) {
    const c = headerToken.charCodeAt(i)
    const m = challengeToken.charCodeAt(i % challengeToken.length)
    token += String.fromCharCode(c ^ m)
  }
  return token
}
