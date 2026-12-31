import { createInterface } from "node:readline"
import process from "node:process"
import { KahootGame, type DisconnectCause } from "./kahoot/session.js"
import type { BotState, Question } from "./types.js"

type AnswerMode = "random" | "none" | "correct"

interface Args {
  pin: string
  bots: number
  mode: AnswerMode
  raw: boolean
}

const USAGE = "Uso: bun run src/index.ts <PIN> <numeroBot> [--answer random|none|correct] [--raw]"
const MODES: readonly string[] = ["random", "none", "correct"]
const ANSWER_DELAY_MIN_MS = 200
const ANSWER_DELAY_MAX_MS = 800

const STATE_LABEL: Partial<Record<BotState, string>> = {
  joining: "connessione in corso",
  waiting: "dentro",
  "two-step": "in attesa codice",
  question: "domanda",
  answered: "risposta data",
  ended: "quiz finito",
  left: "uscito",
  error: "errore",
}

const CAUSE_LABEL: Record<DisconnectCause, string> = {
  network: "connessione persa",
  ended: "partita terminata",
  locked: "partita bloccata o piena",
  other: "errore di connessione",
}

function isMode(value: string | undefined): value is AnswerMode {
  return value !== undefined && MODES.includes(value)
}

export function parseArgs(argv: string[]): Args {
  const positional: string[] = []
  let mode: AnswerMode = "random"
  let raw = false
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === undefined) continue
    if (arg === "--raw") {
      raw = true
    } else if (arg === "--answer" || arg.startsWith("--answer=")) {
      const value = arg === "--answer" ? argv[++i] : arg.slice("--answer=".length)
      if (!isMode(value)) throw new Error(`valore di --answer non valido: ${value ?? "(mancante)"}`)
      mode = value
    } else if (arg.startsWith("--")) {
      throw new Error(`opzione sconosciuta: ${arg}`)
    } else {
      positional.push(arg)
    }
  }
  const [pin, count] = positional
  if (positional.length !== 2 || pin === undefined || count === undefined) {
    throw new Error("servono PIN e numero di bot")
  }
  if (!/^\d+$/.test(pin)) throw new Error(`PIN non valido: ${pin}`)
  if (!/^\d+$/.test(count) || Number(count) < 1) throw new Error(`numero di bot non valido: ${count}`)
  return { pin, bots: Number(count), mode, raw }
}

function log(text: string): void {
  console.log(`[${new Date().toTimeString().slice(0, 8)}] ${text}`)
}

function isAnswerable(question: Question): boolean {
  if (question.choices.length === 0) return false
  return (
    question.type === "quiz" ||
    question.type === "true_false" ||
    question.type === "survey" ||
    question.type === "multiple_select_quiz"
  )
}

function pickChoice(question: Question, mode: AnswerMode): number | number[] {
  const index = mode === "random" ? Math.floor(Math.random() * question.choices.length) : 0
  return question.type === "multiple_select_quiz" ? [index] : index
}

function describeQuestion(question: Question): string {
  const lines = [`Domanda ${question.index + 1} [${question.type}, ${Math.round(question.timeLimitMs / 1000)}s]: ${question.title ?? "(senza testo)"}`]
  question.choices.forEach((choice, i) => {
    lines.push(`    ${i}) ${choice.text ?? (choice.image ? "(immagine)" : "(vuota)")}`)
  })
  return lines.join("\n")
}

function main(): void {
  let args: Args
  try {
    args = parseArgs(process.argv.slice(2))
  } catch (err) {
    console.error(`Errore: ${err instanceof Error ? err.message : String(err)}\n${USAGE}`)
    process.exit(2)
  }
  const { pin, bots, mode, raw } = args

  const game = new KahootGame({
    pin,
    // --raw dumps every frame verbatim, prefixed with its direction.
    tapFrame: raw ? (direction, text) => log(`${direction === "in" ? "<<" : ">>"} ${text}`) : undefined,
  })
  const lastState = new Map<string, BotState>()
  const shownQuestions = new Set<number>()
  const scheduled = new Set<string>()
  const timers = new Set<ReturnType<typeof setTimeout>>()
  let closing = false

  const rl = createInterface({ input: process.stdin })

  const nickOf = (id: string): string => game.snapshot()[id]?.nick ?? id

  const shutdown = (code = 0): void => {
    if (closing) return
    closing = true
    for (const timer of timers) clearTimeout(timer)
    game.stop()
    rl.close()
    log("Chiuso.")
    process.exit(code)
  }

  const finishIfDone = (): void => {
    const states = Object.values(game.snapshot()).map((bot) => bot.state)
    const done = states.every((state) => state === "left" || state === "error" || state === "ended")
    if (done) shutdown(states.every((state) => state === "error") ? 1 : 0)
  }

  const sendAnswer = (id: string, question: Question): void => {
    if (!game.snapshot()[id]?.canAnswer) return
    const choice = pickChoice(question, mode)
    const sent = game.answerBot(id, choice)
    const shown = Array.isArray(choice) ? choice.join(",") : String(choice)
    if (sent?.ok) log(`${nickOf(id)}: risposta inviata (${shown})`)
    else log(`${nickOf(id)}: risposta non inviata (${sent?.reason ?? "bot sconosciuto"})`)
  }

  game.on("update", (snapshot) => {
    let askTwoStep = false
    for (const [id, bot] of Object.entries(snapshot)) {
      if (lastState.get(id) === bot.state) continue
      lastState.set(id, bot.state)
      const label = STATE_LABEL[bot.state]
      if (!label) continue
      const detail = bot.errorMessage ? ` (${bot.errorMessage})` : ""
      log(`${bot.nick}: ${label}${detail}`)
      if (bot.state === "two-step") askTwoStep = true
    }
    if (askTwoStep) log("Inserisci il codice two-step (4 cifre da 0 a 3 senza ripetizioni, es. 0123) e premi Invio")
  })

  game.on("questionStart", ({ question }) => {
    const answerable = isAnswerable(question)
    if (!shownQuestions.has(question.index)) {
      shownQuestions.add(question.index)
      log(describeQuestion(question))
      if (mode !== "none" && !answerable) log(`Tipo "${question.type}" non gestito: i bot non rispondono`)
    }
    if (mode === "none" || !answerable) return
    for (const [id, bot] of Object.entries(game.snapshot())) {
      const key = `${id}:${question.index}`
      if (!bot.canAnswer || scheduled.has(key)) continue
      scheduled.add(key)
      const delay = ANSWER_DELAY_MIN_MS + Math.random() * (ANSWER_DELAY_MAX_MS - ANSWER_DELAY_MIN_MS)
      const timer = setTimeout(() => {
        timers.delete(timer)
        sendAnswer(id, question)
      }, delay)
      timers.add(timer)
    }
  })

  game.on("questionResult", ({ botId, result }) => {
    const verdict = result.correct === true ? "corretta" : result.correct === false ? "sbagliata" : "esito n/d"
    log(`${nickOf(botId)}: ${verdict}, +${result.points ?? 0} punti, totale ${result.totalScore}, posizione ${result.rank}`)
  })

  game.on("quizEnd", ({ botId, result }) => {
    const counts =
      result.correctCount !== null && result.incorrectCount !== null
        ? `, ${result.correctCount} giuste e ${result.incorrectCount} sbagliate`
        : ""
    log(`${nickOf(botId)}: quiz finito, posizione ${result.rank}, punteggio ${result.totalScore}${counts}`)
    finishIfDone()
  })

  game.on("disconnected", ({ botId, cause }) => {
    const bot = game.snapshot()[botId]
    const detail = bot?.errorMessage ? `: ${bot.errorMessage}` : ""
    log(`${nickOf(botId)}: disconnesso, ${CAUSE_LABEL[cause]}${detail}`)
    finishIfDone()
  })

  rl.on("line", (raw) => {
    const line = raw.trim()
    if (line.toLowerCase() === "q") {
      shutdown()
      return
    }
    if (line === "") return
    if (!/^\d{4}$/.test(line)) {
      log("Codice non valido: servono 4 cifre")
      return
    }
    const waiting = Object.entries(game.snapshot()).filter(([, bot]) => bot.state === "two-step")
    if (waiting.length === 0) {
      log("Nessun bot in attesa del codice two-step")
      return
    }
    for (const [id, bot] of waiting) {
      if (game.submitTwoStep(id, line)) log(`${bot.nick}: codice inviato`)
      else log(`${bot.nick}: codice rifiutato (servono 4 cifre da 0 a 3 senza ripetizioni)`)
    }
  })
  rl.on("close", () => shutdown())
  rl.on("SIGINT", () => shutdown())
  process.on("SIGINT", () => shutdown())

  for (let i = 1; i <= bots; i++) {
    game.addBot({
      nick: `Orbit-${i}`,
      automode: false,
      ritardoMinMs: ANSWER_DELAY_MIN_MS,
      ritardoMaxMs: ANSWER_DELAY_MAX_MS,
      rispostaPerSecondo: 0,
      probabilitaErrore: 0,
    })
  }

  log(`PIN ${pin}, ${bots} bot, risposte: ${mode}. Scrivi "q" o premi Ctrl+C per uscire.`)
  if (mode === "correct") log('Modalità "correct": la risposta giusta non è nota prima del risultato, i bot rispondono sempre con 0')

  game.start().catch((err: unknown) => {
    log(`Errore in avvio: ${err instanceof Error ? err.message : String(err)}`)
    shutdown(1)
  })
}

// Only auto-start as a script: importing the module from tests must not run a game.
// (`import.meta.main` is true for every file bun loads, tests included, so it is not enough.)
if (process.argv[1]?.replaceAll("\\", "/").endsWith("src/index.ts")) main()
