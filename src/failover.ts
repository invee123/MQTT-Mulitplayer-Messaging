import { resolveConfig } from './brokers.js'
import { generateRoomCode, normalizeRoomCode, randomToken } from './codes.js'
import { createMqttGuestRoom, createMqttHostRoom } from './room.js'
import type {
  FailoverReplica,
  HostHandoffPayload,
  MqttHostOptions,
  MqttRoomConfig,
  MqttSubscriberOptions,
  RoomCallbacks,
  RoomError,
  RoomTransport,
} from './types.js'

/** Host-only options for a failover room (connection settings come from `config`). */
export type FailoverHostOptions<TState, TIntent, TSecret, TChat> = Omit<
  MqttHostOptions<TState, TIntent, TSecret, TChat>,
  | keyof MqttRoomConfig
  | 'initialCode'
  | 'peerId'
  | 'hostSessionId'
  | 'hostEpoch'
  | 'fallbackHostId'
  | 'replicateForFailover'
  | 'onSuperseded'
>

/** Guest-only options for a failover room (connection settings come from `config`). */
export type FailoverGuestOptions<TState, TIntent, TChat> = Omit<
  MqttSubscriberOptions<TState, TIntent, TChat>,
  | keyof MqttRoomConfig
  | 'peerId'
  | 'initialHostId'
  | 'initialHostSessionId'
  | 'initialHostEpoch'
  | 'onFailoverTakeover'
>

export type FailoverRoomCallbacks<TState, TIntent, TSecret, TChat> = RoomCallbacks<TState, TIntent, TChat> & {
  /**
   * This device switched role. On `'host'` (a takeover) adopt `replica.state`,
   * `replica.secret` and `replica.meta` as the authoritative game, then keep
   * calling `broadcast` as a normal host. On `'guest'` (stepped down because a
   * newer host exists) drop host-only state and wait for `onSnapshot`.
   */
  onRoleChange?: (role: 'host' | 'guest', replica?: FailoverReplica<TState, TSecret, TChat>) => void
}

export type FailoverRoomOptions<TState, TIntent, TSecret, TChat> = {
  /** Start as the room's host (creator) or as a guest joining `code`. */
  role: 'host' | 'guest'
  /** Room code. Required for guests; generated for hosts when omitted. */
  code?: string
  /**
   * Stable peer ID for this device across role switches. Defaults to the creator ID
   * (`<peerPrefix><CODE>`) for hosts and a random guest ID for guests. Persist it
   * (e.g. sessionStorage) if a reloaded tab should keep its seat.
   */
  peerId?: string
  /**
   * Host epoch to start at when `role` is `'host'`. Use 0 (default) when creating a
   * room. A device that reloads and re-opens its old room as host with epoch 0 will
   * step down automatically if a player has taken over meanwhile.
   */
  hostEpoch?: number
  config?: MqttRoomConfig
  host?: FailoverHostOptions<TState, TIntent, TSecret, TChat>
  guest?: FailoverGuestOptions<TState, TIntent, TChat>
}

export type FailoverRoomTransport<TState, TIntent, TSecret, TChat> = RoomTransport<TState, TIntent, TSecret, TChat> & {
  readonly role: 'host' | 'guest'
  readonly code: string
  readonly clientId: string
  /** Current host epoch as far as this device knows (0 = original creator). */
  readonly epoch: number
}

/**
 * Star-topology room where any player can keep the session alive.
 *
 * The host publishes a full replica (state, secret, roster, chat) to the room.
 * If the host goes quiet (~12 s without HELLO: phone locked, tab frozen, network
 * lost), players take over in join order, one every `failoverStaggerMs`, until a
 * new host is heard. The new host announces a higher epoch, so guests and displays
 * follow it and the old host steps down to a guest when it wakes up.
 *
 * Trade-off: the replica is unredacted, so hidden information (answers, secret
 * roles, card hands) is readable by any player who inspects network traffic.
 */
export function createMqttFailoverRoom<TState = unknown, TIntent = unknown, TSecret = void, TChat = unknown>(
  callbacks: FailoverRoomCallbacks<TState, TIntent, TSecret, TChat>,
  options: FailoverRoomOptions<TState, TIntent, TSecret, TChat>,
): FailoverRoomTransport<TState, TIntent, TSecret, TChat> {
  const config = options.config ?? {}
  const cfg = resolveConfig(config)
  if (options.role === 'guest' && !options.code) {
    throw new Error('createMqttFailoverRoom: guests need a room code')
  }
  const code = options.code
    ? normalizeRoomCode(options.code, cfg.codeLength)
    : generateRoomCode(cfg.codeLength)
  const creatorId = `${cfg.peerPrefix}${code}`
  const clientId =
    options.peerId ?? (options.role === 'host' ? creatorId : `${cfg.peerPrefix}g-${randomToken(7)}`)

  let role: 'host' | 'guest' = options.role
  let epoch = options.hostEpoch ?? 0
  let current: RoomTransport<TState, TIntent, TSecret, TChat>
  let closed = false

  const { onRoleChange, ...roomCallbacks } = callbacks

  const startHost = (replica?: FailoverReplica<TState, TSecret, TChat>) => {
    role = 'host'
    current = createMqttHostRoom<TState, TIntent, TSecret, TChat>(roomCallbacks, {
      ...config,
      ...options.host,
      initialCode: code,
      peerId: clientId,
      hostSessionId: randomToken(8),
      hostEpoch: epoch,
      replicateForFailover: true,
      // Late joiners and stragglers still address the creator; listen there too.
      ...(clientId !== creatorId ? { fallbackHostId: creatorId } : {}),
      ...(replica
        ? {
            initialState: replica.state,
            ...(replica.secret !== undefined ? { initialSecret: replica.secret } : {}),
            initialPeerIds: replica.peerIds.filter((id) => id !== clientId),
            initialDisplayPeerIds: replica.displayPeerIds,
            initialPeerNames: replica.peerNames,
            initialChatHistory: replica.chatHistory,
          }
        : {}),
      onSuperseded(hostPeerId, newEpoch, hostSessionId) {
        queueMicrotask(() => stepDown(hostPeerId, newEpoch, hostSessionId))
      },
    })
  }

  const startGuest = (hostId?: string, hostSessionId?: string) => {
    role = 'guest'
    current = createMqttGuestRoom<TState, TIntent, TSecret, TChat>(code, roomCallbacks, {
      ...config,
      ...options.guest,
      peerId: clientId,
      ...(hostId ? { initialHostId: hostId } : {}),
      ...(hostSessionId ? { initialHostSessionId: hostSessionId } : {}),
      initialHostEpoch: epoch,
      onFailoverTakeover(replica) {
        queueMicrotask(() => takeOver(replica as FailoverReplica<TState, TSecret, TChat>))
      },
    })
  }

  const takeOver = (replica: FailoverReplica<TState, TSecret, TChat>) => {
    if (closed || role !== 'guest') return
    current.abandon?.()
    epoch = Math.max(epoch, replica.epoch) + 1
    startHost(replica)
    onRoleChange?.('host', replica)
  }

  const stepDown = (hostId: string, newEpoch: number, hostSessionId?: string) => {
    if (closed || role !== 'host') return
    current.abandon?.()
    epoch = Math.max(epoch, newEpoch)
    startGuest(hostId, hostSessionId)
    onRoleChange?.('guest')
  }

  if (role === 'host') startHost()
  else startGuest()

  return {
    get role() {
      return role
    },
    get code() {
      return code
    },
    get clientId() {
      return clientId
    },
    get epoch() {
      return epoch
    },
    broadcast(state: TState, secret?: TSecret) {
      current.broadcast(state, secret)
    },
    broadcastChat(message: TChat) {
      current.broadcastChat(message)
    },
    sendIntent(intent: TIntent) {
      current.sendIntent(intent)
    },
    sendTyping(typing: boolean) {
      current.sendTyping(typing)
    },
    kickPeer(peerId: string) {
      current.kickPeer(peerId)
    },
    sendError(peerId: string, error: RoomError) {
      current.sendError?.(peerId, error)
    },
    sendSession(peerId: string, playerId: string, playerToken: string) {
      current.sendSession?.(peerId, playerId, playerToken)
    },
    initiateHostHandoff(
      targetPeerId: string,
      payload: HostHandoffPayload<TState, TChat>,
      handoffOpts?: { retryMs?: number; timeoutMs?: number },
    ) {
      return current.initiateHostHandoff?.(targetPeerId, payload, handoffOpts) ?? Promise.resolve(false)
    },
    requestSync() {
      current.requestSync?.()
    },
    abandon() {
      closed = true
      current.abandon?.()
    },
    close() {
      closed = true
      current.close()
    },
  }
}
