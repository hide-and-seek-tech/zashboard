import { getSingboxClient, probeSingboxChannel } from '@/api/singbox/client'
import type { StreamHandle } from '@/api/singbox/streams'
import { subscribeStream } from '@/api/singbox/subscriptions'
import { apiVersion } from '@/assembly/backend'
import { LOG_LEVEL, PROXY_TYPE } from '@/constant'
import {
  ConnectionEventType,
  LogLevel as PbLogLevel,
  type ConnectionEvents,
  type Group,
  type GroupItem,
  type Groups,
  type OutboundList,
  type Connection as PbConnection,
  type Log as PbLog,
  type Status,
} from '@/gen/daemon/started_service_pb'
import { iconReflectList } from '@/store/settings'
import type { Connection, Log, Proxy } from '@/types'
import { shallowRef } from 'vue'
import { proxyGroupList, proxyMap, proxyProviederList } from '../proxies/state'
import type {
  ConnectionAccessor,
  ConnectionsPayload,
  Driver,
  MemorySample,
  ProxiesPayload,
  RulesPayload,
  Stream,
  TrafficSample,
} from './types'

const unsupported = (feature: string) =>
  Promise.reject(new Error(`sing-box: ${feature} unsupported`))

let startedAtCache = 0

// --- 代理流状态 ---

let groups = new Map<string, Group>()
let outbounds = new Map<string, GroupItem>()
let proxyHandles: StreamHandle[] = []
let proxySessionKey = ''
let proxyReady: Promise<void> | null = null

type URLTestWaiter = {
  resolve: () => void
  reject: (reason: Error) => void
  timer: ReturnType<typeof setTimeout>
}

const urlTestWaiters = new Set<URLTestWaiter>()

const resolveURLTestWaiters = () => {
  for (const waiter of urlTestWaiters) {
    clearTimeout(waiter.timer)
    waiter.resolve()
  }
  urlTestWaiters.clear()
}

const rejectURLTestWaiters = (reason: Error) => {
  for (const waiter of urlTestWaiters) {
    clearTimeout(waiter.timer)
    waiter.reject(reason)
  }
  urlTestWaiters.clear()
}

const waitForURLTestResult = (timeout: number) => {
  let waiter!: URLTestWaiter
  const promise = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(
      () => {
        urlTestWaiters.delete(waiter)
        reject(new Error('sing-box URL test result timeout'))
      },
      Math.max(5000, timeout) + 1000,
    )

    waiter = { resolve, reject, timer }
    urlTestWaiters.add(waiter)
  })

  return {
    promise,
    cancel: () => {
      clearTimeout(waiter.timer)
      urlTestWaiters.delete(waiter)
    },
  }
}

const getHistoryFromItem = (item: GroupItem): Proxy['history'] =>
  item.urlTestDelay > 0
    ? [{ time: new Date(Number(item.urlTestTime) * 1000).toISOString(), delay: item.urlTestDelay }]
    : []

const nodeToProxy = (item: GroupItem): Proxy => ({
  name: item.tag,
  type: item.type,
  now: '',
  history: getHistoryFromItem(item),
  extra: {},
  icon: '',
})

// 由 gRPC 流数据直接重建共享代理状态(无 clash 的 provider / GLOBAL / 排序等概念)。
const rebuildProxies = () => {
  const proxies: Record<string, Proxy> = {}

  for (const item of outbounds.values()) {
    proxies[item.tag] = nodeToProxy(item)
  }
  for (const group of groups.values()) {
    for (const item of group.items) {
      if (!proxies[item.tag]) proxies[item.tag] = nodeToProxy(item)
    }
  }
  for (const group of groups.values()) {
    proxies[group.tag] = {
      name: group.tag,
      type: group.type,
      now: group.selected,
      all: group.items.map((i) => i.tag),
      selectable: group.selectable,
      history: [],
      extra: {},
      icon: '',
    }
  }
  for (const group of groups.values()) {
    for (const item of group.items) {
      const node = proxies[item.tag]
      if (node && !node.all?.length && item.urlTestDelay > 0) {
        node.history = getHistoryFromItem(item)
      }
    }
  }
  for (const iconReflect of iconReflectList.value) {
    const node = proxies[iconReflect.name]
    if (node) node.icon = iconReflect.icon
  }

  proxyMap.value = proxies
  proxyGroupList.value = Array.from(groups.values())
    .filter((g) => g.items.length)
    .map((g) => g.tag)
  proxyProviederList.value = []
}

const stopProxyStreams = () => {
  proxyHandles.forEach((h) => h.close())
  proxyHandles = []
  rejectURLTestWaiters(new Error('sing-box proxy stream closed'))
  proxySessionKey = ''
  proxyReady = null
}

const ensureProxySession = () => {
  const backend = getSingboxClient()
  if (!backend) {
    stopProxyStreams()
    groups = new Map()
    outbounds = new Map()
    return
  }
  if (proxySessionKey === activeBackendUuid() && proxyHandles.length) return

  stopProxyStreams()
  groups = new Map()
  outbounds = new Map()
  proxySessionKey = activeBackendUuid()

  let resolveReady!: () => void
  let resolved = false
  proxyReady = new Promise<void>((r) => (resolveReady = r))

  proxyHandles = [
    subscribeStream<Groups>('groups', (msg) => {
      groups = new Map()
      for (const g of msg.group) groups.set(g.tag, g)
      rebuildProxies()
      if (!resolved) {
        resolved = true
        resolveReady()
      } else {
        // URLTest RPC 只负责启动任务；历史记录更新后，结果才会通过此订阅推送。
        resolveURLTestWaiters()
      }
    }),
    subscribeStream<OutboundList>('outbounds', (msg) => {
      outbounds = new Map()
      for (const o of msg.outbounds) outbounds.set(o.tag, o)
      rebuildProxies()
    }),
  ]
}

const activeBackendUuid = () => {
  // getSingboxClient 按 activeBackend 建单例,这里只需要一个会话键。
  return getSingboxClient() ? 'singbox' : ''
}

const runURLTest = async (outboundTag: string, timeout = 5000) => {
  ensureProxySession()
  if (proxyReady) await proxyReady

  const client = getSingboxClient()?.client
  if (!client) return

  // 先注册等待，避免测速很快时结果推送早于一元 RPC 响应而丢失。
  const result = waitForURLTestResult(timeout)
  try {
    await Promise.all([client.uRLTest({ outboundTag }), result.promise])
  } finally {
    result.cancel()
  }
}

// --- 概览统计流(共享一条 SubscribeStatus 扇出给 memory / traffic)---

type StatusListener = (status: Status) => void
const statusListeners = new Set<StatusListener>()
let statusHandle: StreamHandle | null = null
let latestStatus: Status | null = null

const closeSharedStatusStream = () => {
  statusHandle?.close()
  statusHandle = null
  latestStatus = null
}

const ensureSharedStatusStream = () => {
  if (statusHandle) return
  statusHandle = subscribeStream<Status>('status', (status) => {
    latestStatus = status
    statusListeners.forEach((listener) => listener(status))
  })
}

const subscribeStatus = <T>(map: (status: Status) => T): Stream<T> => {
  const data = shallowRef<T>()
  const listener: StatusListener = (status) => {
    data.value = map(status)
  }

  statusListeners.add(listener)
  ensureSharedStatusStream()
  if (latestStatus) listener(latestStatus)

  return {
    data,
    close: () => {
      statusListeners.delete(listener)
      if (statusListeners.size === 0) closeSharedStatusStream()
    },
  }
}

// --- 连接流 ---

const splitHostPort = (value: string): [string, string] => {
  if (!value) return ['', '']
  const idx = value.lastIndexOf(':')
  if (idx === -1) return [value, '']

  let host = value.slice(0, idx)
  const port = value.slice(idx + 1)

  if (host.startsWith('[') && host.endsWith(']')) {
    host = host.slice(1, -1)
  }

  return [host, port]
}

const asSingbox = (connection: Connection) => connection as PbConnection

const getNetwork = (c: PbConnection) => {
  const [, destinationPort] = splitHostPort(c.destination)

  if ((destinationPort === '443' || c.domain) && c.network === 'udp') {
    return 'quic'
  }

  return c.network
}

const getHostname = (c: PbConnection) => c.domain || splitHostPort(c.destination)[0]

const connectionAccessor: ConnectionAccessor = {
  chains: (connection) => {
    const c = asSingbox(connection)

    return c.chainList.length ? c.chainList : [c.outbound].filter(Boolean)
  },
  download: (connection) => Number(asSingbox(connection).downlinkTotal),
  upload: (connection) => Number(asSingbox(connection).uplinkTotal),
  start: (connection) => Number(asSingbox(connection).createdAt),
  rule: (connection) => asSingbox(connection).rule,
  rulePayload: () => '',
  sourceIP: (connection) => splitHostPort(asSingbox(connection).source)[0],
  sourcePort: (connection) => splitHostPort(asSingbox(connection).source)[1],
  network: (connection) => getNetwork(asSingbox(connection)),
  networkType: (connection) => {
    const c = asSingbox(connection)

    return `${c.inboundType} | ${getNetwork(c)}`
  },
  hostname: (connection) => getHostname(asSingbox(connection)),
  host: (connection) => {
    const c = asSingbox(connection)
    const [, destinationPort] = splitHostPort(c.destination)
    const host = getHostname(c)

    if (host.includes(':')) {
      return `[${host}]:${destinationPort}`
    }
    return `${host}:${destinationPort}`
  },
  process: (connection) => {
    const processInfo = asSingbox(connection).processInfo
    const processPath = processInfo?.processPath ?? ''

    return processInfo?.packageNames[0] || processPath.replace(/^.*[/\\](.*)$/, '$1') || '-'
  },
  destination: (connection) => {
    const c = asSingbox(connection)

    return splitHostPort(c.destination)[0] || c.domain
  },
  inboundUser: (connection) => {
    const c = asSingbox(connection)

    return c.user || c.inbound || '-'
  },
  sniffHost: (connection) => asSingbox(connection).domain,
  remoteAddress: (connection) => asSingbox(connection).destination,
  isDirect: (connection) => {
    const c = asSingbox(connection)
    const type = c.outboundType.toLowerCase()

    return type === PROXY_TYPE.Direct || c.outbound.toLowerCase() === PROXY_TYPE.Direct
  },
  smartBlock: () => undefined,
}

const subscribeConnections = (): Stream<ConnectionsPayload> => {
  const data = shallowRef<ConnectionsPayload>()
  const conns = new Map<string, Connection>()
  let newlyClosed: Connection[] = []
  let timer: ReturnType<typeof setTimeout> | null = null

  const enrich = (c: PbConnection | Connection, down: number, up: number): Connection =>
    Object.assign({}, c, { downloadSpeed: down, uploadSpeed: up }) as Connection

  const close = (id: string, base?: PbConnection | Connection) => {
    const c = base ?? conns.get(id)
    conns.delete(id)
    if (c) newlyClosed.push(enrich(c, 0, 0))
  }

  const emit = () => {
    timer = null
    data.value = { connections: Array.from(conns.values()), closed: newlyClosed }
    newlyClosed = []
  }
  const scheduleEmit = () => {
    if (timer) return
    timer = setTimeout(emit, 100)
  }

  const handle = subscribeStream<ConnectionEvents>('connections', (msg) => {
    if (msg.reset) conns.clear()

    for (const event of msg.events) {
      const downDelta = Number(event.downlinkDelta)
      const upDelta = Number(event.uplinkDelta)

      switch (event.type) {
        case ConnectionEventType.CONNECTION_EVENT_NEW:
          if (event.connection) {
            if (event.connection.closedAt > 0n) close(event.id, event.connection)
            else conns.set(event.id, enrich(event.connection, 0, 0))
          }
          break
        case ConnectionEventType.CONNECTION_EVENT_UPDATE: {
          if (event.connection) {
            if (event.connection.closedAt > 0n) close(event.id, event.connection)
            else conns.set(event.id, enrich(event.connection, downDelta, upDelta))
          } else {
            const prev = conns.get(event.id)
            if (prev) {
              const s = asSingbox(prev)
              conns.set(
                event.id,
                enrich(
                  {
                    ...s,
                    uplinkTotal: s.uplinkTotal + event.uplinkDelta,
                    downlinkTotal: s.downlinkTotal + event.downlinkDelta,
                  },
                  downDelta,
                  upDelta,
                ),
              )
            }
          }
          break
        }
        case ConnectionEventType.CONNECTION_EVENT_CLOSED:
          close(event.id, event.connection)
          break
      }
    }
    scheduleEmit()
  })

  return {
    data,
    close: () => {
      if (timer) clearTimeout(timer)
      handle.close()
    },
  }
}

// --- 日志 ---

const logLevelToType = (level: PbLogLevel): Log['type'] => {
  switch (level) {
    case PbLogLevel.PANIC:
      return LOG_LEVEL.Panic
    case PbLogLevel.FATAL:
      return LOG_LEVEL.Fatal
    case PbLogLevel.ERROR:
      return LOG_LEVEL.Error
    case PbLogLevel.WARN:
      return LOG_LEVEL.Warning
    case PbLogLevel.DEBUG:
      return LOG_LEVEL.Debug
    case PbLogLevel.TRACE:
      return LOG_LEVEL.Trace
    default:
      return LOG_LEVEL.Info
  }
}

const logLevelFilterFromParam = (level?: string): PbLogLevel | null | undefined => {
  switch (level?.toLowerCase()) {
    case 'panic':
      return PbLogLevel.PANIC
    case 'fatal':
      return PbLogLevel.FATAL
    case 'error':
      return PbLogLevel.ERROR
    case 'warning':
    case 'warn':
      return PbLogLevel.WARN
    case 'info':
      return PbLogLevel.INFO
    case 'debug':
      return PbLogLevel.DEBUG
    case 'trace':
      return PbLogLevel.TRACE
    case 'silent':
      return null
    default:
      return undefined
  }
}

// --- Driver ---

export const singboxDriver: Driver = {
  type: 'singbox',

  reset: () => {
    stopProxyStreams()
    groups = new Map()
    outbounds = new Map()
    closeSharedStatusStream()
    statusListeners.clear()
  },

  system: {
    probe: (backend, timeout, signal) => probeSingboxChannel(backend, timeout, signal),
    fetchVersion: async () => {
      const client = getSingboxClient()?.client
      if (!client) return ''
      const v = await client.getVersion({})
      apiVersion.value = v.apiVersion
      try {
        const started = await client.getStartedAt({})
        startedAtCache = Number(started.startedAt)
      } catch {
        startedAtCache = 0
      }
      return v.version.includes('sing-box') ? v.version : `sing-box ${v.version}`
    },
    apiVersion: () => apiVersion.value,
    startedAt: () => startedAtCache,
    upgradeCore: () => unsupported('core upgrade'),
    restartCore: () => unsupported('core restart'),
    upgradeUI: () => unsupported('dashboard upgrade'),
    getStorage: () => unsupported('synced settings'),
    setStorage: () => unsupported('synced settings'),
    deleteStorage: () => unsupported('synced settings'),
  },

  metrics: {
    traffic: () =>
      subscribeStatus<TrafficSample>((status) => ({
        down: Number(status.downlink),
        up: Number(status.uplink),
        downTotal: Number(status.downlinkTotal),
        upTotal: Number(status.uplinkTotal),
      })),
    memory: () =>
      subscribeStatus<MemorySample>((status) => ({
        inuse: Number(status.memory),
        goroutines: status.goroutines,
      })),
    fetchRuntimeStats: () => unsupported('runtime stats'),
  },

  proxies: {
    fetch: async (): Promise<ProxiesPayload> => {
      ensureProxySession()
      if (proxyReady) await proxyReady
      rebuildProxies()
      return { proxies: proxyMap.value, providers: [] }
    },
    select: async (group, name) => {
      const client = getSingboxClient()?.client
      const proxyGroup = proxyMap.value[group]
      if (!client || proxyGroup?.selectable === false) return

      await client.selectOutbound({ groupTag: group, outboundTag: name })
      const current = groups.get(group)
      if (current) {
        current.selected = name
        rebuildProxies()
      }
    },
    clearFixed: () => unsupported('clear fixed'),
    testNode: async (name, _url, timeout) => {
      await runURLTest(name, timeout)
      return proxyMap.value[name]?.history.at(-1)?.delay ?? 0
    },
    testProviderNode: () => unsupported('provider node test'),
    testGroup: async (group, _url, timeout) => {
      await runURLTest(group, timeout)
      const result: Record<string, number> = {}
      for (const name of proxyMap.value[group]?.all ?? []) {
        result[name] = proxyMap.value[name]?.history.at(-1)?.delay ?? 0
      }
      return result
    },
    updateProvider: () => unsupported('provider update'),
    healthCheckProvider: () => unsupported('provider health check'),
    fetchSmartWeights: () => unsupported('smart weights'),
    flushSmartWeights: () => unsupported('smart weights'),
  },

  rules: {
    fetch: async (): Promise<RulesPayload> => {
      // sing-box gRPC API 不提供规则列表。
      return { rules: [], providers: [] }
    },
    updateProvider: () => unsupported('rule provider update'),
    toggleDisabled: () => unsupported('rule toggle'),
  },

  config: {
    fetch: async () => {
      const client = getSingboxClient()?.client
      const { defaultConfig } = await import('../config')
      if (!client) return { ...defaultConfig }
      const status = await client.getClashModeStatus({})
      return {
        ...defaultConfig,
        mode: status.currentMode,
        'mode-list': status.modeList,
        modes: status.modeList,
      }
    },
    patch: async (config) => {
      if (typeof config.mode !== 'string') return
      const client = getSingboxClient()?.client
      if (client) await client.setClashMode({ mode: config.mode })
    },
    reload: () => unsupported('config reload'),
    load: () => unsupported('config load'),
    updateGeoData: () => unsupported('geo data update'),
    flushFakeIP: () => unsupported('fake-ip flush'),
    flushDNSCache: () => unsupported('dns cache flush'),
    queryDNS: () => unsupported('dns query'),
  },

  logs: {
    subscribe: (level, onBatch) => {
      const filter = logLevelFilterFromParam(level)

      return subscribeStream<PbLog>('logs', (msg) => {
        const batch: Log[] = []
        for (const m of msg.messages) {
          if (filter === null || (filter !== undefined && m.level > filter)) continue
          batch.push({ type: logLevelToType(m.level), payload: m.message })
        }
        if (batch.length) onBatch(batch)
      })
    },
  },

  connections: {
    accessor: connectionAccessor,
    subscribe: subscribeConnections,
    disconnect: async (id) => {
      await getSingboxClient()?.client.closeConnection({ id })
    },
    disconnectAll: async () => {
      await getSingboxClient()?.client.closeAllConnections({})
    },
    block: () => unsupported('connection block'),
  },
}
