import { decodePackets, encodePublish, type MqttWebSocketLike } from '../../src/signal.ts'

export function waitFor(predicate: () => boolean, timeoutMs: number): Promise<void> {
  const start = Date.now()
  return new Promise((resolve, reject) => {
    const tick = () => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() - start > timeoutMs) {
        reject(new Error(`Timeout after ${timeoutMs}ms`))
        return
      }
      setTimeout(tick, 30)
    }
    tick()
  })
}

function parseRemainingLength(bytes: Uint8Array, start: number): { length: number; next: number } {
  let multiplier = 1
  let length = 0
  let pos = start
  while (pos < bytes.length) {
    const byte = bytes[pos++]
    length += (byte & 0x7f) * multiplier
    if ((byte & 0x80) === 0) return { length, next: pos }
    multiplier *= 128
  }
  return { length, next: pos }
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer
}

export function createMockBrokers() {
  const brokers = new Map<string, Set<MockSocket>>()
  const retained = new Map<string, Map<string, string>>()
  const connectClientIds: string[] = []

  class MockSocket implements MqttWebSocketLike {
    static CONNECTING = 0
    static OPEN = 1
    static CLOSED = 3

    readonly url: string
    binaryType = 'blob'
    readyState = MockSocket.CONNECTING
    onopen: ((event: unknown) => void) | null = null
    onmessage: ((event: { data: unknown }) => void) | null = null
    onerror: ((event: unknown) => void) | null = null
    onclose: ((event: { code?: number; reason?: string; wasClean?: boolean }) => void) | null = null
    clientId = ''
    topics = new Set<string>()

    constructor(url: string) {
      this.url = url
      let set = brokers.get(url)
      if (!set) {
        set = new Set()
        brokers.set(url, set)
      }
      set.add(this)
      queueMicrotask(() => {
        if (this.readyState !== MockSocket.CONNECTING) return
        this.readyState = MockSocket.OPEN
        this.onopen?.({})
      })
    }

    deliver(bytes: Uint8Array) {
      if (this.readyState !== MockSocket.OPEN) return
      this.onmessage?.({ data: toArrayBuffer(bytes) })
    }

    send(data: string | ArrayBufferLike | ArrayBufferView) {
      if (this.readyState !== MockSocket.OPEN) return
      const bytes =
        data instanceof ArrayBuffer
          ? new Uint8Array(data)
          : ArrayBuffer.isView(data)
            ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
            : new TextEncoder().encode(data)
      const packetType = bytes[0] >> 4

      if (packetType === 1) {
        const { next } = parseRemainingLength(bytes, 1)
        const idLen = (bytes[next + 10] << 8) | bytes[next + 11]
        this.clientId = new TextDecoder().decode(bytes.subarray(next + 12, next + 12 + idLen))
        connectClientIds.push(this.clientId)
        this.deliver(new Uint8Array([0x20, 0x02, 0x00, 0x00]))
        return
      }

      if (packetType === 8) {
        const { next } = parseRemainingLength(bytes, 1)
        const packetId = (bytes[next] << 8) | bytes[next + 1]
        const topicLen = (bytes[next + 2] << 8) | bytes[next + 3]
        const topic = new TextDecoder().decode(bytes.subarray(next + 4, next + 4 + topicLen))
        this.topics.add(topic)
        this.deliver(new Uint8Array([0x90, 0x03, packetId >> 8, packetId & 0xff, 0x00]))
        const retMap = retained.get(this.url)
        const retPayload = retMap?.get(topic)
        if (retPayload !== undefined) {
          this.deliver(encodePublish(topic, retPayload, true))
        }
        return
      }

      if (packetType === 3) {
        const { packets } = decodePackets(bytes)
        for (const pkt of packets) {
          if (pkt.type !== 'PUBLISH') continue
          if (pkt.retain) {
            let retMap = retained.get(this.url)
            if (!retMap) {
              retMap = new Map()
              retained.set(this.url, retMap)
            }
            if (pkt.payload === '') {
              retMap.delete(pkt.topic)
            } else {
              retMap.set(pkt.topic, pkt.payload)
            }
          }
          const out = encodePublish(pkt.topic, pkt.payload, Boolean(pkt.retain))
          for (const peer of brokers.get(this.url) ?? []) {
            if (peer.topics.has(pkt.topic)) peer.deliver(out)
          }
        }
      }
    }

    close() {
      if (this.readyState === MockSocket.CLOSED) return
      this.readyState = MockSocket.CLOSED
      brokers.get(this.url)?.delete(this)
      this.onclose?.({ code: 1000 })
    }
  }

  return {
    MockSocket,
    connectClientIds,
    dropUrl(url: string) {
      for (const sock of [...(brokers.get(url) ?? [])]) {
        sock.close()
      }
    },
    publishFromServer(topic: string, payload: unknown) {
      const encoded = JSON.stringify(payload)
      const frame = encodePublish(topic, encoded)
      for (const sockets of brokers.values()) {
        for (const socket of sockets) {
          if (socket.topics.has(topic)) socket.deliver(frame)
        }
      }
    },
  }
}

