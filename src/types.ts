export interface Choice {
  text: string | null
  image: { url: string } | null
}

export type QuestionType =
  | "quiz"
  | "true_false"
  | "multiple_select_quiz"
  | "jumble"
  | "slider"
  | "open_ended"
  | "survey"
  | "word_cloud"
  | "content"
  | "unknown"

export interface SliderRange {
  min: number
  max: number
  step: number
}

export interface Question {
  index: number
  type: QuestionType
  title: string | null
  choices: Choice[]
  image: { url: string } | null
  imageAlt: string | null
  timeLimitMs: number
  slider?: SliderRange
  raw: Record<string, unknown>
}

export type Answer =
  | { kind: "choice"; index: number }
  | { kind: "choices"; indices: number[] }
  | { kind: "order"; order: number[] }
  | { kind: "number"; value: number }
  | { kind: "text"; value: string }
  | { kind: "none" }

export interface QuestionResult {
  index: number | null
  correct: boolean | null
  points: number | null
  totalScore: number
  rank: number
  correctChoices: number[] | null
  answerText: string | null
}

export interface QuizEnd {
  rank: number
  totalScore: number
  correctCount: number | null
  incorrectCount: number | null
}

export interface BotConfig {
  nick: string
  automode: boolean
  ritardoMinMs: number
  ritardoMaxMs: number
  rispostaPerSecondo: number
  probabilitaErrore: number
}

export type BotState =
  | "idle"
  | "joining"
  | "waiting"
  | "question"
  | "answered"
  | "two-step"
  | "ended"
  | "left"
  | "error"

export interface BotSnapshot {
  nick: string
  state: BotState
  canAnswer: boolean
  lastAnswer: Answer | null
  lastResult: QuestionResult | null
  totalScore: number
  rank: number
  errorMessage: string | null
}
