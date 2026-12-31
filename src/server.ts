import { readFileSync } from "fs"
import { join, dirname } from "path"
import { fileURLToPath } from "url"
import { KahootGame } from "./kahoot/session.js"
import type { Question, QuestionResult } from "./types.js"

// ---------------------------------------------------------------------------
// Bootstrap
// ---------------------------------------------------------------------------

const __dirname = dirname(fileURLToPath(import.meta.url))
const pageHtml = readFileSync(join(__dirname, "page.html"), "utf-8")

// ---------------------------------------------------------------------------
// Session store
// ---------------------------------------------------------------------------

interface Session {
  game: KahootGame
  botId: string
  nick: string
  phase: "ready" | "start" | "result" | "end" | "question"
  question: Question | null
  correct: number[] | null
  lastResult: { correct: boolean | null; points: number | null } | null
  ended: boolean
  error: string | null
  lastSeen: number
}

const sessions = new Map<string, Session>()
const MAX_SESSIONS = 50

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function json(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json" },
  })
}

function getSession(id: string): Session | undefined {
  return sessions.get(id)
}

// ---------------------------------------------------------------------------
// Cleanup: rimuove sessioni inattive da più di 10 minuti
// ---------------------------------------------------------------------------

setInterval(() => {
  const cutoff = Date.now() - 10 * 60 * 1000
  for (const [id, session] of sessions) {
    if (session.lastSeen < cutoff) {
      try {
        session.game.stop()
      } catch {
        // ignora
      }
      sessions.delete(id)
    }
  }
}, 60_000)

// ---------------------------------------------------------------------------
// Fetch handler
// ---------------------------------------------------------------------------

async function handleFetch(req: Request): Promise<Response> {
  const url = new URL(req.url)
  const { pathname } = url

  try {
    // --- Static ---
    if ((pathname === "/" || pathname === "/page.html") && req.method === "GET") {
      return new Response(pageHtml, {
        status: 200,
        headers: { "Content-Type": "text/html; charset=utf-8" },
      })
    }

    if (pathname === "/healthz" && req.method === "GET") {
      return new Response("ok", { status: 200 })
    }

    // --- /api/join ---
    if (pathname === "/api/join" && req.method === "POST") {
      if (sessions.size >= MAX_SESSIONS) {
        return json({ error: "troppe sessioni attive" }, 503)
      }

      let body: Record<string, unknown>
      try {
        body = (await req.json()) as Record<string, unknown>
      } catch {
        return json({ error: "body JSON non valido" }, 400)
      }

      const pinRaw = typeof body["pin"] === "string" ? body["pin"].trim() : ""
      const nickRaw = typeof body["nick"] === "string" ? body["nick"].trim() : ""

      if (!/^\d{6,8}$/.test(pinRaw)) {
        return json({ error: "pin non valido: deve essere 6-8 cifre" }, 400)
      }
      if (nickRaw.length < 1 || nickRaw.length > 20) {
        return json({ error: "nick non valido: deve essere 1-20 caratteri" }, 400)
      }

      const id = crypto.randomUUID()
      const game = new KahootGame({ pin: pinRaw })

      const session: Session = {
        game,
        botId: "",
        nick: nickRaw,
        phase: "ready",
        question: null,
        correct: null,
        lastResult: null,
        ended: false,
        error: null,
        lastSeen: Date.now(),
      }
      sessions.set(id, session)

      const botId = game.addBot({
        nick: nickRaw,
        automode: false,
        ritardoMinMs: 200,
        ritardoMaxMs: 800,
        rispostaPerSecondo: 1,
        probabilitaErrore: 0,
      })
      session.botId = botId

      // Registra eventi
      game.on("questionReady", ({ question }) => {
        session.question = question
        session.phase = "ready"
        session.correct = null
        session.lastResult = null
      })
      game.on("questionStart", ({ question }) => {
        session.question = question
        session.phase = "question"
        session.correct = null
        session.lastResult = null
      })
      game.on("questionResult", ({ botId: bid, result }: { botId: string; result: QuestionResult }) => {
        if (bid !== session.botId) return
        session.phase = "result"
        session.lastResult = { correct: result.correct, points: result.points }
        if (result.correctChoices && result.correctChoices.length > 0) {
          session.correct = result.correctChoices
        }
      })
      game.on("quizEnd", ({ botId: bid }: { botId: string }) => {
        if (bid !== session.botId) return
        session.phase = "end"
        session.ended = true
      })
      game.on("disconnected", ({ botId: bid, cause }: { botId: string; cause: string }) => {
        if (bid !== session.botId) return
        if (!session.ended) {
          session.error = `disconnesso: ${cause}`
        }
      })

      try {
        await game.start()
      } catch (err) {
        try {
          game.stop()
        } catch {
          // ignora
        }
        sessions.delete(id)
        return json({ error: "impossibile entrare nella partita" }, 502)
      }

      return json({ id }, 201)
    }

    // --- /api/state ---
    if (pathname === "/api/state" && req.method === "GET") {
      const id = url.searchParams.get("id") ?? ""
      const session = getSession(id)
      if (!session) return json({ error: "sessione non trovata" }, 404)

      session.lastSeen = Date.now()

      const snap = session.game.snapshot()[session.botId]
      const state = session.ended ? "ended" : (snap?.state ?? "error")
      const twoStep = state === "two-step"
      const error = snap?.errorMessage ?? session.error ?? null

      // question incluso solo se state è "question" oppure phase è "result"
      const showQuestion = state === "question" || session.phase === "result"

      const responseBody = {
        state,
        nick: session.nick,
        twoStep,
        error,
        question: showQuestion ? session.question : null,
        correct: session.correct ?? null,
        lastResult: session.lastResult ?? null,
      }

      return json(responseBody, 200)
    }

    // --- /api/answer ---
    if (pathname === "/api/answer" && req.method === "POST") {
      let body: Record<string, unknown>
      try {
        body = (await req.json()) as Record<string, unknown>
      } catch {
        return json({ error: "body JSON non valido" }, 400)
      }

      const id = typeof body["id"] === "string" ? body["id"] : ""
      const session = getSession(id)
      if (!session) return json({ error: "sessione non trovata" }, 404)

      const choice = body["choice"]
      if (typeof choice !== "number" || !Number.isInteger(choice) || choice < 0) {
        return json({ error: "choice deve essere un intero >= 0" }, 400)
      }

      const result = session.game.answerBot(session.botId, choice)
      if (!result.ok) {
        return json({ error: result.reason }, 409)
      }
      return json({ ok: true }, 200)
    }

    // --- /api/twostep ---
    if (pathname === "/api/twostep" && req.method === "POST") {
      let body: Record<string, unknown>
      try {
        body = (await req.json()) as Record<string, unknown>
      } catch {
        return json({ error: "body JSON non valido" }, 400)
      }

      const id = typeof body["id"] === "string" ? body["id"] : ""
      const session = getSession(id)
      if (!session) return json({ error: "sessione non trovata" }, 404)

      const code = typeof body["code"] === "string" ? body["code"] : ""
      if (!/^\d{4}$/.test(code)) {
        return json({ error: "code deve essere esattamente 4 cifre" }, 400)
      }

      const ok = session.game.submitTwoStep(session.botId, code)
      if (!ok) {
        return json({ error: "codice rifiutato" }, 409)
      }
      return json({ ok: true }, 200)
    }

    // --- 404 ---
    return json({ error: "non trovato" }, 404)
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err)
    return json({ error: message }, 500)
  }
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

Bun.serve({
  port: Number(process.env["PORT"] ?? 3000),
  hostname: "0.0.0.0",
  idleTimeout: 255,
  fetch: handleFetch,
})

console.log(`Server in ascolto su http://0.0.0.0:${process.env["PORT"] ?? 3000}`)
