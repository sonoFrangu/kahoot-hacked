export interface RawMessage {
  channel?: string
  clientId?: string
  data?: {
    id?: number
    type?: string
    content?: string
    gameid?: string
    [key: string]: unknown
  }
  ext?: {
    ack?: boolean
    timesync?: { l?: number; o?: number; tc?: number; ts?: number; p?: number }
    [key: string]: unknown
  }
  [key: string]: unknown
}

/**
 * Outgoing CometD message: unlike `RawMessage` (what we parse off the wire,
 * where `channel` may be absent on malformed/partial frames), anything we
 * send must always carry a concrete channel.
 */
export interface OutMessage {
  channel: string
  clientId?: string
  id?: string
  subscription?: string
  connectionType?: string
  advice?: Record<string, unknown>
  successful?: boolean
  data?: {
    id?: number
    type?: string
    content?: string
    gameid?: string
    host?: string
    name?: string
    [key: string]: unknown
  }
  ext?: Record<string, unknown>
}
