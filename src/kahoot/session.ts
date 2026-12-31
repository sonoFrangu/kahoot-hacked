import { Emitter } from "../util/emitter.js"
import type { Answer, BotConfig, BotSnapshot, BotState, Question, QuestionResult, QuizEnd } from "../types.js"
import { JoinError, KahootClient, type SendResult, type WebSocketFactory } from "./client.js"
import { toAnswer, toQuestion, toQuizEnd, toResult, toUpcoming } from "./normalize.js"
import type { RawMessage } from "./raw.js"
import { TwoStepGate, parseSequence, recoveryRequest, twoStepAnswer, twoStepEvent } from "./two-step.js"

const PLAYER_CHANNEL = "/service/player"

// IDs observed on /service/player, documented by kahoot.js and related
// reverse-engineering projects (GET_READY, START_QUESTION, GAME_OVER,
// REVEAL_ANSWER). The two-step auth IDs (51/52/53) are handled separately by
// `twoStepEvent`.
const MSG_GET_READY = 1
const MSG_START_QUESTION = 2
const MSG_GAME_OVER = 3
const MSG_REVEAL_ANSWER = 8

/** How often a bot renames itself after "duplicate name" before giving up. */
const MAX_NICK_RETRIES = 3

/** Phase of the single question block every bot in the game is tracking. */
type GamePhase = "ready" | "start" | "result" | "end" | null

export type DisconnectCause = "network" | "ended" | "locked" | "other"

export interface KahootGameEvents {
  /** The host has queued the next block; the question text/choices are known but it hasn't started yet. */
  questionReady: { question: Question; startsInMs: number }
  /** The question is live; bots may answer now. */
  questionStart: { question: Question }
  /** A specific bot's answer was scored. */
  questionResult: { botId: string; result: QuestionResult }
  /** A specific bot reached the end of the quiz. */
  quizEnd: { botId: string; result: QuizEnd }
  /** A specific bot's connection ended and won't be retried. */
  disconnected: { botId: string; cause: DisconnectCause }
  /** Fires after any state change relevant to the UI; carries a fresh snapshot. */
  update: Record<string, BotSnapshot>
  [key: string]: unknown
}

export interface KahootGameOptions {
  /** Game PIN every bot joins. */
  pin: string
  wsFactory?: WebSocketFactory
  fetchImpl?: typeof fetch
  /** Debug sink for every raw socket frame, forwarded to each bot's client. */
  tapFrame?: (direction: "in" | "out", text: string) => void
  now?: () => number
  random?: () => number
}

interface BotRecord {
  id: string
  config: BotConfig
  client: KahootClient
  state: BotState
  lastAnswer: Answer | null
  lastResult: QuestionResult | null
  totalScore: number
  rank: number
  errorMessage: string | null
  twoStepGate: TwoStepGate
  unsubscribers: Array<() => void>
  /** How many times the name has been suffixed after a "duplicate name" refusal. */
  nickRetries: number
}

/**
 * Runs a single Kahoot game for a pool of bots. Each bot owns its own
 * `KahootClient` (its own WebSocket, its own login), but the question
 * timeline is shared: all bots in a game see the same GET_READY /
 * START_QUESTION / REVEAL_ANSWER / GAME_OVER sequence, so we fold that into
 * one `currentQuestion`/`phase` pair and use it to align bots that join
 * mid-game (`addBot` after `start()`).
 */
export class KahootGame extends Emitter<KahootGameEvents> {
  private readonly pin: string
  private readonly wsFactory?: WebSocketFactory
  private readonly fetchImpl?: typeof fetch
  private readonly tapFrame?: (direction: "in" | "out", text: string) => void
  private readonly now?: () => number
  private readonly random?: () => number

  private readonly bots = new Map<string, BotRecord>()
  private counter = 0
  private running = false

  private currentQuestionValue: Question | null = null
  private phase: GamePhase = null

  constructor(options: KahootGameOptions) {
    super()
    this.pin = options.pin
    this.wsFactory = options.wsFactory
    this.fetchImpl = options.fetchImpl
    this.tapFrame = options.tapFrame
    this.now = options.now
    this.random = options.random
  }

  /** Registers a bot. If the game is already running, it connects right away and is aligned to the current question. */
  addBot(config: BotConfig): string {
    const id = `bot-${++this.counter}`
    const client = new KahootClient({
      nick: config.nick,
      wsFactory: this.wsFactory,
      fetchImpl: this.fetchImpl,
      now: this.now,
      random: this.random,
      tapFrame: this.tapFrame,
    })
    const bot: BotRecord = {
      id,
      config,
      client,
      state: "idle",
      lastAnswer: null,
      lastResult: null,
      totalScore: 0,
      rank: 0,
      errorMessage: null,
      twoStepGate: new TwoStepGate(),
      unsubscribers: [],
      nickRetries: 0,
    }
    this.wireBot(bot)
    this.bots.set(id, bot)
    if (this.running) {
      void this.connectBot(bot)
    }
    this.emitUpdate()
    return id
  }

  /** Disconnects and forgets a bot. */
  removeBot(id: string): void {
    const bot = this.bots.get(id)
    if (!bot) return
    for (const off of bot.unsubscribers) off()
    bot.client.close()
    this.bots.delete(id)
    this.emitUpdate()
  }

  /** A UI-friendly snapshot of every bot, keyed by its id. */
  snapshot(): Record<string, BotSnapshot> {
    const result: Record<string, BotSnapshot> = {}
    for (const bot of this.bots.values()) {
      result[bot.id] = {
        nick: bot.config.nick,
        state: bot.state,
        canAnswer: this.canAnswer(bot),
        lastAnswer: bot.lastAnswer,
        lastResult: bot.lastResult,
        totalScore: bot.totalScore,
        rank: bot.rank,
        errorMessage: bot.errorMessage,
      }
    }
    return result
  }

  /** Connects every registered bot to `pin`. Further bots added later connect immediately, see `addBot`. */
  async start(): Promise<void> {
    this.running = true
    await Promise.all([...this.bots.values()].map((bot) => this.connectBot(bot)))
  }

  /** Closes every bot's connection. A second call does nothing. The game can be reused by calling `start()` again. */
  stop(): void {
    if (!this.running) return
    this.running = false
    for (const bot of this.bots.values()) {
      bot.client.close()
      bot.state = "left"
    }
    this.emitUpdate()
  }

  /** The question block every bot is currently aligned to, if any. */
  currentQuestion(): Question | null {
    return this.currentQuestionValue
  }

  /** Whether a game has been started and not stopped. */
  isRunning(): boolean {
    return this.running
  }

  /** Whether this bot is on a live question and has not answered it yet. */
  canAnswer(bot: BotRecord): boolean {
    return bot.state === "question"
  }

  /**
   * Answers on behalf of one bot. Only valid while that bot is on a live
   * question, so a double click (or a late tap) cannot spam the server.
   */
  answerBot(id: string, choice: number | number[] | string): SendResult {
    const bot = this.bots.get(id)
    if (!bot) return { ok: false, reason: "not connected", detail: "unknown bot" }
    if (!this.canAnswer(bot)) return { ok: false, reason: "not connected", detail: `bot is ${bot.state}` }
    const sent = bot.client.answer(choice)
    if (!sent.ok) return sent
    bot.lastAnswer = toAnswer(choice)
    bot.state = "answered"
    this.emitUpdate()
    return sent
  }

  /** Sends the two-step code for one bot. The answer (52 or 51) arrives later on `/service/player`. */
  submitTwoStep(id: string, code: string): boolean {
    const bot = this.bots.get(id)
    if (!bot) return false
    const sequence = parseSequence(code)
    if (!sequence) return false
    const clientId = bot.client.getClientId()
    if (!clientId) {
      bot.twoStepGate.rejected()
      bot.errorMessage = "not connected"
      this.emitUpdate()
      return false
    }
    const sent = bot.client.send(twoStepAnswer(this.pin, sequence, clientId))
    if (!sent.ok) {
      bot.twoStepGate.rejected()
      bot.errorMessage = sent.reason
      this.emitUpdate()
      return false
    }
    bot.state = "waiting"
    bot.errorMessage = null
    this.emitUpdate()
    return true
  }

  private wireBot(bot: BotRecord): void {
    const offMessage = bot.client.on("message", (msg) => this.handleMessage(bot, msg))
    const offClosed = bot.client.on("closed", ({ reason, retrying }) => this.handleClosed(bot, reason, retrying))
    bot.unsubscribers.push(offMessage, offClosed)
  }

  private async connectBot(bot: BotRecord): Promise<void> {
    bot.state = "joining"
    bot.errorMessage = null
    this.emitUpdate()
    try {
      await bot.client.connect(this.pin)
    } catch (err) {
      if (!this.retryDuplicateName(bot, err)) {
        bot.state = "error"
        bot.errorMessage = err instanceof Error ? err.message : String(err)
        this.emit("disconnected", { botId: bot.id, cause: mapConnectError(err) })
        this.emitUpdate()
      }
      return
    }
    if (!this.running) {
      // stop() ran while the connection was being opened.
      bot.client.close()
      return
    }
    bot.state = "waiting"
    this.alignLateBot(bot)
    this.emitUpdate()
  }

  /**
   * Retries a bot whose login the server refused because its name is taken, by
   * adding a numeric suffix. Bounded, so a permanently refused name cannot loop.
   */
  private retryDuplicateName(bot: BotRecord, err: unknown): boolean {
    if (!(err instanceof JoinError) || err.code !== "duplicate_name") return false
    if (bot.nickRetries >= MAX_NICK_RETRIES) return false
    if (!this.running) return false
    bot.nickRetries++
    bot.config.nick = `${bot.config.nick}-${bot.nickRetries}`
    // The client carries the nick it was built with, so it has to be rebuilt.
    for (const off of bot.unsubscribers) off()
    bot.client.close()
    const client = new KahootClient({
      nick: bot.config.nick,
      wsFactory: this.wsFactory,
      fetchImpl: this.fetchImpl,
      now: this.now,
      random: this.random,
      tapFrame: this.tapFrame,
    })
    bot.client = client
    bot.unsubscribers = []
    this.wireBot(bot)
    void this.connectBot(bot)
    return true
  }

  /** Mirrors the shared current question onto a bot that only just connected. */
  private alignLateBot(bot: BotRecord): void {
    if (!this.currentQuestionValue) return
    switch (this.phase) {
      case "ready":
        bot.state = "waiting"
        break
      case "start":
        bot.state = "question"
        break
      case "result":
        bot.state = "answered"
        break
      case "end":
        bot.state = "ended"
        break
      default:
        break
    }
  }

  private handleMessage(bot: BotRecord, msg: RawMessage): void {
    if (msg.channel !== PLAYER_CHANNEL || !msg.data) return

    const twoStep = twoStepEvent(msg)
    if (twoStep) {
      this.handleTwoStep(bot, twoStep)
      return
    }

    const content = parseContent(msg.data.content)
    switch (msg.data.id) {
      case MSG_GET_READY: {
        const { question, startsInMs } = toUpcoming(content)
        this.currentQuestionValue = question
        this.phase = "ready"
        bot.state = "waiting"
        this.emit("questionReady", { question, startsInMs })
        break
      }
      case MSG_START_QUESTION: {
        const question = toQuestion(content)
        this.currentQuestionValue = question
        this.phase = "start"
        bot.state = "question"
        bot.lastAnswer = null
        this.emit("questionStart", { question })
        break
      }
      case MSG_REVEAL_ANSWER: {
        const result = toResult(content)
        this.phase = "result"
        bot.state = "answered"
        bot.lastResult = result
        bot.totalScore = result.totalScore
        bot.rank = result.rank
        this.emit("questionResult", { botId: bot.id, result })
        break
      }
      case MSG_GAME_OVER: {
        const result = toQuizEnd(content)
        this.phase = "end"
        bot.state = "ended"
        bot.totalScore = result.totalScore
        bot.rank = result.rank
        this.emit("quizEnd", { botId: bot.id, result })
        break
      }
      default:
        break
    }
    this.emitUpdate()
  }

  private handleTwoStep(bot: BotRecord, event: NonNullable<ReturnType<typeof twoStepEvent>>): void {
    if (event === "correct") {
      bot.twoStepGate.confirmed()
      bot.errorMessage = null
      // Once the two-step challenge is confirmed, the controller expects a
      // recovery-data request so the player can resume normal play.
      const clientId = bot.client.getClientId()
      if (clientId) bot.client.send(recoveryRequest(this.pin, clientId))
    } else if (event === "wrong") {
      bot.twoStepGate.rejected()
      bot.state = "two-step"
      bot.errorMessage = "wrong two-step code"
    } else if (bot.twoStepGate.shouldAsk(event)) {
      bot.state = "two-step"
    }
    this.emitUpdate()
  }

  private handleClosed(bot: BotRecord, _reason: string, retrying: boolean): void {
    if (retrying) {
      bot.state = "waiting"
      this.emitUpdate()
      return
    }
    const cause: DisconnectCause = this.phase === "end" || bot.state === "ended" ? "ended" : "network"
    bot.state = "left"
    this.emit("disconnected", { botId: bot.id, cause })
    this.emitUpdate()
  }

  private emitUpdate(): void {
    this.emit("update", this.snapshot())
  }
}

function mapConnectError(err: unknown): DisconnectCause {
  if (err instanceof JoinError && err.code === "locked") return "locked"
  return "other"
}

function parseContent(content: string | undefined): Record<string, unknown> {
  if (!content) return {}
  try {
    const parsed: unknown = JSON.parse(content)
    return parsed !== null && typeof parsed === "object" ? (parsed as Record<string, unknown>) : {}
  } catch {
    return {}
  }
}
