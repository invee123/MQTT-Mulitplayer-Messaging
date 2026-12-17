import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { createMqttFailoverRoom, type FailoverRoomTransport } from '../src/failover.ts'
import { createMqttDisplayRoom, createMqttGuestRoom, hostOutranks } from '../src/room.ts'
import type { FailoverReplica, RoomInfo } from '../src/types.ts'
import { createMockBrokers, waitFor } from './helpers/mockBroker.ts'

type State = { version: number; moves: string[]; target: number | null }
type Intent = { type: 'move'; label: string }
type Secret = number

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

function fastConfig(mock: ReturnType<typeof createMockBrokers>) {
  return {
    topicPrefix: 'fo/v1/room',
    peerPrefix: 'fo-',
    displayPeerPrefix: 'fo-d-',
    brokers: ['wss://mock-a.local/mqtt', 'wss://mock-b.local/mqtt'],
    WebSocketImpl: mock.MockSocket,
    document: null,
    window: null,
    timing: {
      helloIntervalMs: 40,
      hostDownAfterMs: 300,
      hostCheckIntervalMs: 20,
      failoverStaggerMs: 250,
      peerPingMs: 60,
      joinRetryMs: 60,
      replicaRefreshMs: 120,
      peerStaleMs: 5_000,
    },
  }
}

/** A tiny "game": the host applies moves and broadcasts; guests render snapshots. */
function createPlayer(
  name: string,
  role: 'host' | 'guest',
  mock: ReturnType<typeof createMockBrokers>,
  code?: string,
  extra: { hostEpoch?: number; peerId?: string } = {},
) {
  const record = {
    name,
    snapshots: [] as State[],
    roles: [] as Array<'host' | 'guest'>,
    replicas: [] as FailoverReplica<State, Secret, never>[],
    hostChanges: [] as string[],
    statuses: [] as RoomInfo[],
    state: { version: 1, moves: [], target: null } as State,
    secret: 42 as Secret,
    room: null as unknown as FailoverRoomTransport<State, Intent, Secret, never>,
  }
  const broadcast = () => record.room.broadcast(record.state, record.secret)
  record.room = createMqttFailoverRoom<State, Intent, Secret, never>(
    {
      onStatus: (info) => record.statuses.push(info),
      onSnapshot: (s) => record.snapshots.push(s),
      onHostChanged: (id) => record.hostChanges.push(id),
      onPeerChange: () => broadcast(),
      onIntent: (intent) => {
        record.state = {
          ...record.state,
          version: record.state.version + 1,
          moves: [...record.state.moves, intent.label],
        }
        broadcast()
      },
      onRoleChange: (nextRole, replica) => {
        record.roles.push(nextRole)
        if (nextRole === 'host' && replica) {
          record.replicas.push(replica)
          record.state = replica.state
          record.secret = replica.secret ?? record.secret
        }
      },
    },
    {
      role,
      code,
      ...extra,
      config: fastConfig(mock),
      host: {
        sanitizeForPeer: (s) => ({ ...s, target: null }),
        sanitizeForBaseline: (s) => ({ ...s, target: null }),
      },
      guest: { getStateVersion: (s) => s.version },
    },
  )
  return record
}

describe('automatic host failover', () => {
  it('orders hosts by epoch, then by peer id', () => {
    assert.equal(hostOutranks({ id: 'b', epoch: 1 }, { id: 'a', epoch: 0 }), true)
    assert.equal(hostOutranks({ id: 'a', epoch: 1 }, { id: 'b', epoch: 1 }), true)
    assert.equal(hostOutranks({ id: 'b', epoch: 1 }, { id: 'a', epoch: 1 }), false)
  })

  it('lets a player take over when the host vanishes and makes the old host step down on return', async () => {
    const mock = createMockBrokers()
    const host = createPlayer('host', 'host', mock, 'FO11')
    host.state = { version: 5, moves: ['opening'], target: 77 }
    const alice = createPlayer('alice', 'guest', mock, 'FO11')
    await sleep(80)
    const bob = createPlayer('bob', 'guest', mock, 'FO11')
    const tv = { snapshots: [] as State[], hostChanges: [] as string[] }
    const display = createMqttDisplayRoom<State, Intent>(
      'FO11',
      {
        onStatus: () => {},
        onSnapshot: (s) => tv.snapshots.push(s),
        onHostChanged: (id) => tv.hostChanges.push(id),
      },
      fastConfig(mock),
    )
    let returning: ReturnType<typeof createPlayer> | null = null

    try {
      await waitFor(() => alice.snapshots.length > 0 && bob.snapshots.length > 0, 2_000)
      assert.equal(alice.snapshots.at(-1)?.target, null, 'guests still get redacted STATE')

      bob.room.sendIntent({ type: 'move', label: 'bob-1' })
      await waitFor(() => host.state.moves.includes('bob-1'), 2_000)
      ;(host.room as unknown as { broadcastChat: (m: unknown) => void }).broadcastChat({ id: 'c1', text: 'hi' })
      await sleep(300) // let a replica listing both players go out

      // Host phone locks: no LEAVE, it just goes silent.
      host.room.abandon()

      await waitFor(() => alice.roles.includes('host') || bob.roles.includes('host'), 5_000)
      const [newHost, other] = alice.roles.includes('host') ? [alice, bob] : [bob, alice]
      assert.equal(newHost, alice, 'earliest joiner is first in line')
      assert.equal(newHost.room.role, 'host')
      assert.equal(newHost.room.epoch, 1)
      assert.deepEqual(newHost.replicas[0]?.state.moves, ['opening', 'bob-1'])
      assert.equal(newHost.replicas[0]?.secret, 42, 'secret survives the takeover')
      assert.equal(newHost.replicas[0]?.state.target, 77, 'replica is unredacted')
      assert.equal((newHost.replicas[0]?.chatHistory as unknown[]).length, 1, 'chat history survives')

      // The other player follows the new host and can keep playing.
      await waitFor(() => other.hostChanges.includes(newHost.room.clientId), 3_000)
      other.room.sendIntent({ type: 'move', label: 'after-takeover' })
      await waitFor(() => newHost.state.moves.includes('after-takeover'), 3_000)
      await waitFor(
        () => other.snapshots.some((s) => s.moves.includes('after-takeover') && s.target === null),
        3_000,
      )
      assert.equal(other.roles.includes('host'), false, 'only one player takes over')
      await waitFor(() => tv.hostChanges.includes(newHost.room.clientId), 3_000)

      // The original host wakes up / reloads and re-opens its room at epoch 0.
      returning = createPlayer('host-again', 'host', mock, 'FO11', { hostEpoch: 0 })
      await waitFor(() => returning!.roles.includes('guest'), 3_000)
      assert.equal(returning.room.role, 'guest')
      await waitFor(() => returning!.snapshots.some((s) => s.moves.includes('after-takeover')), 3_000)

      // Nobody was pulled back to the stale host.
      await sleep(200)
      assert.equal(other.hostChanges.at(-1), newHost.room.clientId)
      assert.equal(newHost.room.role, 'host')

      // The returning device plays on as a guest under its old ID.
      returning.room.sendIntent({ type: 'move', label: 'creator-back' })
      await waitFor(() => newHost.state.moves.includes('creator-back'), 3_000)
    } finally {
      returning?.room.close()
      display.close()
      bob.room.close()
      alice.room.close()
    }
  })

  it('a late joiner who only knows the room code reaches the new host', async () => {
    const mock = createMockBrokers()
    const host = createPlayer('host', 'host', mock, 'FO22')
    const alice = createPlayer('alice', 'guest', mock, 'FO22')
    let late: ReturnType<typeof createMqttGuestRoom<State, Intent>> | null = null
    try {
      await waitFor(() => alice.snapshots.length > 0, 2_000)
      await sleep(250)
      host.room.abandon()
      await waitFor(() => alice.room.role === 'host', 5_000)

      const lateSnaps: State[] = []
      late = createMqttGuestRoom<State, Intent>(
        'FO22',
        { onStatus: () => {}, onSnapshot: (s) => lateSnaps.push(s) },
        fastConfig(mock),
      )
      await waitFor(() => lateSnaps.length > 0, 3_000)
      late.sendIntent({ type: 'move', label: 'late' })
      await waitFor(() => alice.state.moves.includes('late'), 3_000)
    } finally {
      late?.close()
      alice.room.close()
    }
  })

  it('takes over even if the host froze before its first HELLO reached the guest', async () => {
    const mock = createMockBrokers()
    const cfg = fastConfig(mock)
    const slowHello = { ...cfg, timing: { ...cfg.timing, helloIntervalMs: 60_000 } }
    const host = createMqttFailoverRoom<State, Intent, Secret, never>(
      { onStatus: () => {}, onPeerChange: () => host.broadcast({ version: 1, moves: [], target: 1 }, 42) },
      { role: 'host', code: 'FO44', config: slowHello },
    )
    let tookOver = false
    const alice = createMqttFailoverRoom<State, Intent, Secret, never>(
      { onStatus: () => {}, onRoleChange: (role) => { tookOver = role === 'host' } },
      { role: 'guest', code: 'FO44', config: cfg },
    )
    try {
      await sleep(300) // joined, got STATE + replica, but HELLO is 60 s away
      host.abandon()
      await waitFor(() => tookOver, 3_000)
    } finally {
      alice.close()
    }
  })

  it('does not take over while its own connection is the thing that is down', async () => {
    const mock = createMockBrokers()
    const host = createPlayer('host', 'host', mock, 'FO33')
    const alice = createPlayer('alice', 'guest', mock, 'FO33')
    try {
      await waitFor(() => alice.snapshots.length > 0, 2_000)
      await sleep(250)
      // Drop every socket (both host and guest see a blip); host stays alive and reconnects.
      mock.dropUrl('wss://mock-a.local/mqtt')
      mock.dropUrl('wss://mock-b.local/mqtt')
      await sleep(1_200)
      assert.equal(alice.room.role, 'guest')
      assert.equal(host.room.role, 'host')
    } finally {
      alice.room.close()
      host.room.close()
    }
  })
})
