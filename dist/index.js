"use strict";
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  ControlledReleaseError: () => ControlledReleaseError,
  DEFAULT_RUBRIC: () => DEFAULT_RUBRIC,
  EvalComparatorError: () => EvalComparatorError,
  FrontendArchGateError: () => FrontendArchGateError,
  MissionBackpressureError: () => MissionBackpressureError,
  MissionPipelineError: () => MissionPipelineError,
  MissionSinkError: () => MissionSinkError,
  MlopsRegistryError: () => MlopsRegistryError,
  ModelLineageRegistry: () => ModelLineageRegistry,
  ZeroQ: () => ZeroQ,
  auditDeploymentBundle: () => auditDeploymentBundle,
  auditFrontendArchitecture: () => auditFrontendArchitecture,
  auditFrontendFromLoader: () => auditFrontendFromLoader,
  compactMedallionBatch: () => compactMedallionBatch,
  compareAiArchitectures: () => compareAiArchitectures,
  evaluateMissionPipelineBenchmark: () => evaluateMissionPipelineBenchmark,
  evaluateModelSuite: () => evaluateModelSuite,
  ingestMissionPayloadBatch: () => ingestMissionPayloadBatch,
  processMedallionStream: () => processMedallionStream,
  repairEnvelope: () => repairEnvelope,
  runComparatorEvalSuite: () => runComparatorEvalSuite,
  verifyControlledRelease: () => verifyControlledRelease,
  verifyEnvelope: () => verifyEnvelope
});
module.exports = __toCommonJS(index_exports);

// src/license-validator.ts
var LicenseValidator = class {
  static AUTHOR = "Soumya Debnath";
  static CONTACT = "soumyadebnath1619@gmail.com";
  static validate(options) {
    const key = options?.licenseKey || (typeof process !== "undefined" ? process.env.COMMERCIAL_LICENSE_KEY : void 0);
    const isDev = typeof window !== "undefined" ? window.location.hostname === "localhost" || window.location.hostname === "127.0.0.1" : typeof process !== "undefined" && process.env.NODE_ENV !== "production";
    if (isDev || options?.allowEval) {
      return true;
    }
    if (!key || !key.startsWith("BSL11-")) {
      console.warn(`
================================================================================
\u{1F512} COMMERCIAL USE WARNING \u2014 BUSINESS SOURCE LICENSE 1.1 REQUIRED
Product: ZEROQ | Copyright (c) 2024-2026 Soumya Debnath

Production use of this software requires a valid paid commercial license key.
See LICENSE and COMMERCIAL_LICENSE.md for the applicable terms.

Purchase a commercial license key:
\u{1F4E7} soumyadebnath1619@gmail.com
   https://github.com/itsoumya-d/zeroq/blob/main/COMMERCIAL_LICENSE.md
================================================================================
      `);
      return false;
    }
    return true;
  }
};

// src/events.ts
var EventEmitter = class {
  listeners = {};
  on(event, fn) {
    if (!this.listeners[event]) this.listeners[event] = [];
    this.listeners[event].push(fn);
  }
  off(event, fn) {
    if (!this.listeners[event]) return;
    this.listeners[event] = this.listeners[event].filter((l) => l !== fn);
  }
  emit(event, ...args) {
    if (!this.listeners[event]) return;
    this.listeners[event].forEach((fn) => fn(...args));
  }
};

// src/discovery-client.ts
var DiscoveryClient = class extends EventEmitter {
  ws = null;
  url;
  closed = false;
  constructor(url) {
    super();
    this.url = url;
  }
  connect() {
    if (this.closed) return;
    if (typeof WebSocket === "undefined") return;
    this.ws = new WebSocket(this.url);
    this.ws.onopen = () => {
      if (this.closed) {
        try {
          this.ws?.close();
        } catch {
        }
        return;
      }
      this.emit("connected");
    };
    this.ws.onmessage = (e) => {
      try {
        const msg = JSON.parse(e.data);
        this.emit("message", msg);
      } catch (err) {
        console.warn("ZeroQ: discovery message parse error", err);
      }
    };
    this.ws.onclose = () => this.emit("disconnected");
  }
  send(msg) {
    if (this.closed) return;
    if (typeof WebSocket === "undefined") return;
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }
  close() {
    this.closed = true;
    try {
      this.ws?.close();
    } catch {
    }
    this.ws = null;
  }
};

// src/peer-mesh.ts
var MAX_WS_RECONNECT_ATTEMPTS = 10;
var MAX_PEER_RECONNECT_ATTEMPTS = 10;
var MAX_BACKOFF_MS = 3e4;
var BUFFERED_AMOUNT_LIMIT = 65536;
var PeerMesh = class _PeerMesh extends EventEmitter {
  peers = /* @__PURE__ */ new Map();
  ws = null;
  knownPeers = /* @__PURE__ */ new Set();
  reconnectTimeouts = /* @__PURE__ */ new Map();
  peerAttempts = /* @__PURE__ */ new Map();
  lastSeen = /* @__PURE__ */ new Map();
  pingIntervals = /* @__PURE__ */ new Map();
  pendingTimers = /* @__PURE__ */ new Set();
  discoveryUrl = "";
  topicId = "";
  wsReconnectAttempts = 0;
  closed = false;
  constructor() {
    super();
  }
  /** setTimeout that is tracked, so disconnect() can cancel it. */
  later(fn, ms) {
    const t = setTimeout(() => {
      this.pendingTimers.delete(t);
      if (this.closed) return;
      fn();
    }, ms);
    this.pendingTimers.add(t);
  }
  static jitter(delay) {
    return Math.round(delay * (0.8 + Math.random() * 0.4));
  }
  connect(discoveryUrl, topicId) {
    if (this.closed) return;
    this.discoveryUrl = discoveryUrl;
    this.topicId = topicId;
    if (typeof WebSocket === "undefined") return;
    this.ws = new WebSocket(discoveryUrl);
    this.ws.onopen = () => {
      this.wsReconnectAttempts = 0;
      this.ws?.send(JSON.stringify({ type: "join", topicId }));
    };
    this.ws.onmessage = async (e) => {
      try {
        const msg = JSON.parse(e.data);
        switch (msg.type) {
          case "peer_joined":
            this.knownPeers.add(msg.peerId);
            this.connectToPeer(msg.peerId);
            break;
          case "offer":
            await this.handleOffer(msg.peerId, msg.sdp);
            break;
          case "answer":
            await this.handleAnswer(msg.peerId, msg.sdp);
            break;
          case "ice_candidate":
            await this.handleIceCandidate(msg.peerId, msg.candidate);
            break;
        }
      } catch (err) {
        console.warn("ZeroQ: WebSocket message parse error", err);
      }
    };
    this.ws.onclose = () => {
      if (this.closed) return;
      if (this.wsReconnectAttempts >= MAX_WS_RECONNECT_ATTEMPTS) {
        console.warn("ZeroQ: Max WebSocket reconnect attempts reached");
        this.emit("connection_failed", "Max reconnect attempts");
        return;
      }
      const backoff = _PeerMesh.jitter(Math.min(1e3 * Math.pow(2, this.wsReconnectAttempts), MAX_BACKOFF_MS));
      this.wsReconnectAttempts++;
      this.later(() => this.connect(discoveryUrl, topicId), backoff);
    };
  }
  async connectToPeer(peerId) {
    if (this.closed) return;
    if (this.peers.has(peerId)) return;
    this.knownPeers.add(peerId);
    if (typeof RTCPeerConnection === "undefined") return;
    const pc = new RTCPeerConnection({ iceServers: [{ urls: "stun:stun.l.google.com:19302" }] });
    const dc = pc.createDataChannel(this.topicId);
    this.setupPeer(peerId, pc, dc);
    pc.onicecandidate = (e) => {
      if (e.candidate && this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: "ice_candidate", peerId, candidate: e.candidate }));
      }
    };
    try {
      const offer = await pc.createOffer();
      await pc.setLocalDescription(offer);
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: "offer", peerId, sdp: pc.localDescription }));
      }
    } catch (err) {
      console.error("Error creating offer", err);
      this.handleConnectionFailure(peerId, "offer-failed");
    }
  }
  async handleOffer(peerId, sdp) {
    if (this.closed) return;
    this.knownPeers.add(peerId);
    if (this.peers.has(peerId)) return;
    if (typeof RTCPeerConnection === "undefined") return;
    const pc = new RTCPeerConnection({ iceServers: [{ urls: "stun:stun.l.google.com:19302" }] });
    pc.ondatachannel = (e) => {
      this.setupPeer(peerId, pc, e.channel);
    };
    pc.onicecandidate = (e) => {
      if (e.candidate && this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: "ice_candidate", peerId, candidate: e.candidate }));
      }
    };
    try {
      await pc.setRemoteDescription(new RTCSessionDescription(sdp));
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: "answer", peerId, sdp: pc.localDescription }));
      }
    } catch (err) {
      console.error("Error handling offer", err);
      this.handleConnectionFailure(peerId, "answer-failed");
    }
  }
  async handleAnswer(peerId, sdp) {
    const peer = this.peers.get(peerId);
    if (peer && typeof RTCSessionDescription !== "undefined") {
      try {
        await peer.pc.setRemoteDescription(new RTCSessionDescription(sdp));
      } catch (err) {
        console.error("Error setting remote description", err);
      }
    }
  }
  async handleIceCandidate(peerId, candidate) {
    const peer = this.peers.get(peerId);
    if (peer && typeof RTCIceCandidate !== "undefined") {
      try {
        await peer.pc.addIceCandidate(new RTCIceCandidate(candidate));
      } catch (err) {
        console.error("Error adding ICE candidate", err);
      }
    }
  }
  setupPeer(peerId, pc, dc) {
    this.peers.set(peerId, { pc, dc });
    dc.onopen = () => {
      this.reconnectTimeouts.delete(peerId);
      this.peerAttempts.delete(peerId);
      this.lastSeen.set(peerId, Date.now());
      this.emit("peer_connected", peerId);
      const interval = setInterval(() => {
        if (this.closed) {
          clearInterval(interval);
          return;
        }
        if (dc.readyState === "open") {
          dc.send(JSON.stringify({ type: "__ping__" }));
        }
        const last = this.lastSeen.get(peerId) || 0;
        if (Date.now() - last > 3e4) {
          this.removePeer(peerId);
          this.handleConnectionFailure(peerId, "ping-timeout");
        }
      }, 1e4);
      this.pingIntervals.set(peerId, interval);
      const allPeers = Array.from(this.knownPeers);
      const gossipPeers = allPeers.length <= 10 ? allPeers : allPeers.sort(() => Math.random() - 0.5).slice(0, 10);
      dc.send(JSON.stringify({ type: "__gossip__", peers: gossipPeers }));
    };
    dc.onmessage = (e) => {
      this.lastSeen.set(peerId, Date.now());
      if (typeof e.data === "string") {
        try {
          const msg = JSON.parse(e.data);
          if (msg.type === "__ping__") {
            dc.send(JSON.stringify({ type: "__pong__" }));
            return;
          }
          if (msg.type === "__pong__") {
            return;
          }
          if (msg.type === "__gossip__") {
            const peers = Array.isArray(msg.peers) ? msg.peers : [];
            for (const p of peers) {
              if (typeof p === "string" && !this.knownPeers.has(p)) {
                this.knownPeers.add(p);
                this.connectToPeer(p);
              }
            }
            return;
          }
        } catch (err) {
        }
      }
      this.emit("message_received", e.data);
    };
    dc.onclose = () => {
      this.removePeer(peerId);
      this.handleConnectionFailure(peerId, "datachannel-closed");
    };
    pc.oniceconnectionstatechange = () => {
      if (pc.iceConnectionState === "disconnected" || pc.iceConnectionState === "failed") {
        this.emit("peer_connection_failed", peerId, pc.iceConnectionState);
        this.removePeer(peerId);
        this.handleConnectionFailure(peerId, pc.iceConnectionState);
      }
    };
  }
  removePeer(peerId) {
    const peer = this.peers.get(peerId);
    if (!peer) return;
    this.peers.delete(peerId);
    try {
      peer.dc.close();
    } catch {
    }
    try {
      peer.pc.close();
    } catch {
    }
    const interval = this.pingIntervals.get(peerId);
    if (interval) {
      clearInterval(interval);
      this.pingIntervals.delete(peerId);
    }
    this.lastSeen.delete(peerId);
    this.emit("peer_disconnected", peerId);
  }
  handleConnectionFailure(peerId, reason = "unknown") {
    if (this.closed) return;
    const attempts = (this.peerAttempts.get(peerId) || 0) + 1;
    this.peerAttempts.set(peerId, attempts);
    if (attempts > MAX_PEER_RECONNECT_ATTEMPTS) {
      console.warn(`ZeroQ: giving up on peer ${peerId} after ${MAX_PEER_RECONNECT_ATTEMPTS} attempts (${reason})`);
      this.emit("peer_unreachable", peerId, reason);
      this.reconnectTimeouts.delete(peerId);
      this.peerAttempts.delete(peerId);
      this.knownPeers.delete(peerId);
      return;
    }
    let delay = this.reconnectTimeouts.get(peerId) || 500;
    delay = Math.min(delay * 2, MAX_BACKOFF_MS);
    this.reconnectTimeouts.set(peerId, delay);
    this.later(() => {
      if (!this.peers.has(peerId)) {
        this.connectToPeer(peerId);
      }
    }, _PeerMesh.jitter(delay));
  }
  broadcast(data) {
    let dropped = 0;
    for (const [peerId, { dc }] of this.peers.entries()) {
      if (dc.readyState === "open") {
        if (dc.bufferedAmount > BUFFERED_AMOUNT_LIMIT) {
          dropped++;
          this.emit("message_dropped", peerId, "backpressure", dc.bufferedAmount);
          continue;
        }
        try {
          dc.send(data);
        } catch (err) {
          dropped++;
          this.emit("message_dropped", peerId, "send-error", err);
          console.warn("ZeroQ: broadcast error", err);
        }
      }
    }
    return { peers: this.peers.size, dropped };
  }
  sendToPeer(peerId, data) {
    const peer = this.peers.get(peerId);
    if (peer && peer.dc.readyState === "open") {
      if (peer.dc.bufferedAmount > BUFFERED_AMOUNT_LIMIT) {
        this.emit("message_dropped", peerId, "backpressure", peer.dc.bufferedAmount);
        return;
      }
      try {
        peer.dc.send(data);
      } catch (err) {
        this.emit("message_dropped", peerId, "send-error", err);
        console.warn("ZeroQ: sendToPeer error", err);
      }
    }
  }
  disconnect() {
    this.closed = true;
    for (const t of this.pendingTimers) clearTimeout(t);
    this.pendingTimers.clear();
    for (const interval of this.pingIntervals.values()) clearInterval(interval);
    this.pingIntervals.clear();
    this.ws?.close();
    this.ws = null;
    for (const peerId of [...this.peers.keys()]) {
      this.removePeer(peerId);
    }
    this.reconnectTimeouts.clear();
    this.peerAttempts.clear();
    this.knownPeers.clear();
  }
};

// src/persistence.ts
var PersistenceLayer = class {
  dbName = "zeroq-db";
  storeName = "messages";
  db = null;
  async init() {
    if (typeof indexedDB === "undefined") return;
    return new Promise((resolve, reject) => {
      const request = indexedDB.open(this.dbName, 1);
      request.onerror = () => reject(request.error);
      request.onsuccess = () => {
        this.db = request.result;
        resolve();
      };
      request.onupgradeneeded = (event) => {
        const db = event.target.result;
        if (!db.objectStoreNames.contains(this.storeName)) {
          db.createObjectStore(this.storeName, { keyPath: "id" });
        }
      };
    });
  }
  async save(message) {
    if (!this.db) return;
    return new Promise((resolve, reject) => {
      const transaction = this.db.transaction(this.storeName, "readwrite");
      const store = transaction.objectStore(this.storeName);
      const request = store.put(message);
      request.onsuccess = () => resolve();
      request.onerror = () => reject(request.error);
    });
  }
  async delete(id) {
    if (!this.db) return;
    return new Promise((resolve, reject) => {
      const transaction = this.db.transaction(this.storeName, "readwrite");
      const store = transaction.objectStore(this.storeName);
      const request = store.delete(id);
      request.onsuccess = () => resolve();
      request.onerror = () => reject(request.error);
    });
  }
  async getDeadLetterQueue() {
    if (!this.db) return [];
    return new Promise((resolve, reject) => {
      const transaction = this.db.transaction(this.storeName, "readonly");
      const store = transaction.objectStore(this.storeName);
      const request = store.getAll();
      request.onsuccess = () => {
        const msgs = request.result;
        resolve(msgs.filter((m) => m.retryCount >= 3));
      };
      request.onerror = () => reject(request.error);
    });
  }
};

// src/serializer.ts
var Serializer = class {
  static serialize(msg) {
    return JSON.stringify(msg);
  }
  static deserialize(data) {
    return JSON.parse(data);
  }
};

// src/message-broker.ts
var MAX_RETRIES = 3;
var SEEN_LIMIT = 1e4;
var MessageBroker = class {
  peerMesh;
  persistence;
  topicHandlers = /* @__PURE__ */ new Map();
  queueHandlers = /* @__PURE__ */ new Map();
  seenMessages = /* @__PURE__ */ new Set();
  seenMessagesQueue = [];
  maxRetries;
  dlqSuffix;
  constructor(peerMesh, persistence, options) {
    this.peerMesh = peerMesh;
    this.persistence = persistence;
    this.maxRetries = options?.maxRetries ?? MAX_RETRIES;
    this.dlqSuffix = options?.dlqSuffix ?? ".dlq";
    this.peerMesh.on("message_received", (data) => {
      Promise.resolve(this.handleMessage(data)).catch((err) => {
        console.warn("ZeroQ: failed to handle inbound message", err);
      });
    });
  }
  /**
   * Duplicate suppression. Keyed on id + delivery attempt so that a nack()
   * retry (same id, higher retryCount) is not mistaken for a duplicate of the
   * original delivery — which previously made redelivery unreachable.
   */
  trackMessage(id, attempt = 0) {
    const key = `${id}:${attempt}`;
    if (this.seenMessages.has(key)) {
      return false;
    }
    this.seenMessages.add(key);
    this.seenMessagesQueue.push(key);
    if (this.seenMessagesQueue.length > SEEN_LIMIT) {
      const oldest = this.seenMessagesQueue.shift();
      if (oldest) this.seenMessages.delete(oldest);
    }
    return true;
  }
  async handleMessage(data) {
    let msg;
    try {
      msg = Serializer.deserialize(data);
    } catch (err) {
      console.warn("ZeroQ: dropping unparseable frame from peer");
      return;
    }
    if (!msg || typeof msg !== "object" || typeof msg.id !== "string" || msg.id === "" || typeof msg.topic !== "string") {
      console.warn("ZeroQ: dropping malformed message from peer (missing id/topic)");
      return;
    }
    if (typeof msg.retryCount !== "number" || !Number.isFinite(msg.retryCount) || msg.retryCount < 0) {
      msg.retryCount = 0;
    }
    if (!this.trackMessage(msg.id, msg.retryCount)) {
      return;
    }
    if (typeof msg.expiresAt === "number" && Date.now() > msg.expiresAt) {
      await this.routeToDlq(msg, "message_expired");
      return;
    }
    try {
      await this.persistence.save(msg);
    } catch (err) {
      console.warn("ZeroQ: could not persist inbound message", err);
    }
    if (this.topicHandlers.has(msg.topic)) {
      for (const h of [...this.topicHandlers.get(msg.topic)]) {
        try {
          Promise.resolve(h(msg)).catch((err) => {
            console.warn("ZeroQ: subscriber threw", err);
          });
        } catch (err) {
          console.warn("ZeroQ: subscriber threw", err);
        }
      }
    }
    if (this.queueHandlers.has(msg.topic)) {
      const handlers = this.queueHandlers.get(msg.topic);
      const handler = handlers.shift();
      if (handler) {
        handlers.push(handler);
        const ack = async () => {
          try {
            await this.persistence.delete(msg.id);
          } catch (err) {
            console.warn("ZeroQ: ack failed to remove message", err);
          }
        };
        const nack = async (reason) => {
          try {
            msg.retryCount++;
            if (msg.retryCount < this.maxRetries) {
              await this.persistence.save(msg);
              this.peerMesh.broadcast(Serializer.serialize(msg));
            } else {
              await this.routeToDlq(msg, reason || "exhausted_retries");
            }
          } catch (err) {
            console.warn("ZeroQ: nack failed", err);
          }
        };
        try {
          Promise.resolve(handler(msg, ack, nack)).catch((err) => {
            console.warn("ZeroQ: consumer threw", err);
          });
        } catch (err) {
          console.warn("ZeroQ: consumer threw", err);
        }
      }
    }
  }
  async routeToDlq(msg, reason) {
    const dlqTopic = `${msg.topic}${this.dlqSuffix}`;
    const dlqMessage = {
      ...msg,
      originalTopic: msg.topic,
      topic: dlqTopic,
      dlqReason: reason,
      failedAt: Date.now(),
      retryCount: (msg.retryCount || 0) + 1
    };
    delete dlqMessage.expiresAt;
    delete dlqMessage.ttl;
    try {
      await this.persistence.delete(msg.id);
      await this.persistence.save(dlqMessage);
      this.peerMesh.broadcast(Serializer.serialize(dlqMessage));
    } catch (err) {
      console.warn("ZeroQ: routing to DLQ failed", err);
    }
  }
  async publish(topic, message, options) {
    const now = Date.now();
    const msg = {
      id: crypto.randomUUID(),
      topic,
      payload: message,
      timestamp: now,
      seq: 0,
      retryCount: 0
    };
    if (options?.priority !== void 0) {
      msg.priority = options.priority;
    }
    if (typeof options?.ttl === "number" && options.ttl > 0) {
      msg.ttl = options.ttl;
      msg.expiresAt = now + options.ttl;
    }
    const wire = Serializer.serialize(msg);
    this.trackMessage(msg.id, 0);
    try {
      await this.persistence.save(msg);
    } catch (err) {
      console.warn("ZeroQ: could not persist outbound message", err);
    }
    this.peerMesh.broadcast(wire);
  }
  subscribe(topic, handler) {
    if (!this.topicHandlers.has(topic)) {
      this.topicHandlers.set(topic, []);
    }
    this.topicHandlers.get(topic).push(handler);
    return {
      topic,
      unsubscribe: () => {
        const handlers = (this.topicHandlers.get(topic) || []).filter((h) => h !== handler);
        if (handlers.length === 0) this.topicHandlers.delete(topic);
        else this.topicHandlers.set(topic, handlers);
      }
    };
  }
  consume(queue, handler) {
    if (!this.queueHandlers.has(queue)) {
      this.queueHandlers.set(queue, []);
    }
    this.queueHandlers.get(queue).push(handler);
    return {
      queue,
      unsubscribe: () => {
        const handlers = (this.queueHandlers.get(queue) || []).filter((h) => h !== handler);
        if (handlers.length === 0) this.queueHandlers.delete(queue);
        else this.queueHandlers.set(queue, handlers);
      }
    };
  }
};

// src/zeroq.ts
var ZeroQ = class {
  discoveryClient;
  peerMesh;
  persistence;
  broker;
  discoveryUrl;
  topicId;
  constructor(options) {
    LicenseValidator.validate(options);
    this.discoveryUrl = options?.discoveryUrl || "ws://localhost:8080";
    this.topicId = options?.topicId || "default-topic";
    this.discoveryClient = new DiscoveryClient(this.discoveryUrl);
    this.persistence = new PersistenceLayer();
    this.peerMesh = new PeerMesh();
    this.broker = new MessageBroker(this.peerMesh, this.persistence, {
      maxRetries: options?.maxRetries,
      dlqSuffix: options?.dlqSuffix
    });
    this.init().catch((err) => {
      console.warn("ZeroQ: initialisation failed", err);
    });
  }
  async init() {
    try {
      await this.persistence.init();
    } catch (err) {
      console.warn("ZeroQ: persistence unavailable \u2014 running without durability", err);
    }
    this.discoveryClient.connect();
    this.peerMesh.connect(this.discoveryUrl, this.topicId);
  }
  async createTopic(topic) {
    this.discoveryClient.send({ type: "create_topic", topic });
  }
  async publish(topic, message, options) {
    await this.broker.publish(topic, message, options);
  }
  async subscribe(topic, handler) {
    this.discoveryClient.send({ type: "subscribe", topic });
    return this.broker.subscribe(topic, handler);
  }
  async createQueue(queue) {
    this.discoveryClient.send({ type: "create_queue", queue });
  }
  async enqueue(queue, message, options) {
    await this.broker.publish(queue, message, { priority: options?.priority, ttl: options?.ttl });
  }
  async consume(queue, handler) {
    this.discoveryClient.send({ type: "consume", queue });
    return this.broker.consume(queue, handler);
  }
  async request(topic, message, timeoutMs = 5e3) {
    const replyTo = crypto.randomUUID();
    let sub;
    let timer;
    try {
      return await new Promise((resolve, reject) => {
        timer = setTimeout(() => reject(new Error("Timeout")), timeoutMs);
        sub = this.broker.subscribe(replyTo, (msg) => resolve(msg.payload));
        this.discoveryClient.send({ type: "subscribe", topic: replyTo });
        this.publish(topic, { ...message, replyTo }).catch(reject);
      });
    } finally {
      clearTimeout(timer);
      sub?.unsubscribe();
    }
  }
  async reply(topic, handler) {
    await this.subscribe(topic, async (msg) => {
      const replyTo = msg.replyTo ?? (msg.payload && typeof msg.payload === "object" ? msg.payload.replyTo : void 0);
      if (!replyTo) return;
      try {
        const response = await handler(msg);
        await this.publish(replyTo, response);
      } catch (err) {
        console.warn("ZeroQ: reply handler failed", err);
      }
    });
  }
  disconnect() {
    this.discoveryClient.close();
    this.peerMesh.disconnect();
  }
};

// src/verify-repair.ts
var DEFAULT_RUBRIC = {
  name: "zeroq-envelope-rubric",
  version: 1,
  passing_threshold: 85,
  checks: [
    {
      id: "envelope_structure",
      name: "Envelope Header and Required Fields",
      description: "Verifies that envelope has non-empty id, topic, and numeric timestamp.",
      weight: 25,
      mechanical: true
    },
    {
      id: "topic_format",
      name: "Topic Naming Convention",
      description: "Topic must follow alphanumeric namespace format.",
      weight: 25,
      mechanical: false
    },
    {
      id: "payload_integrity",
      name: "Payload Integrity",
      description: "Payload must be defined and non-null.",
      weight: 25,
      mechanical: false
    },
    {
      id: "ttl_bounds",
      name: "Time-To-Live (TTL) Validity",
      description: "TTL must be a non-negative integer representing expiry in ms.",
      weight: 15,
      mechanical: true
    },
    {
      id: "header_types",
      name: "Headers & Retry Metadata",
      description: "retryCount must be non-negative integer and seq must be numeric.",
      weight: 10,
      mechanical: true
    }
  ]
};
var TOPIC_REGEX = /^[a-zA-Z0-9_\-.]+$/;
function verifyEnvelope(msg, rubric = DEFAULT_RUBRIC) {
  let score = 0;
  const violations = [];
  for (const check of rubric.checks) {
    let passed = false;
    let reason = "";
    if (check.id === "envelope_structure") {
      const hasId = typeof msg.id === "string" && msg.id.trim().length > 0;
      const hasTopic = typeof msg.topic === "string" && msg.topic.trim().length > 0;
      const hasTs = typeof msg.timestamp === "number" && msg.timestamp > 0;
      if (hasId && hasTopic && hasTs) {
        passed = true;
      } else {
        reason = "Missing or invalid id, topic, or timestamp.";
      }
    } else if (check.id === "topic_format") {
      const topic = String(msg.topic || "").trim();
      if (topic && TOPIC_REGEX.test(topic)) {
        passed = true;
      } else {
        reason = `Topic '${topic}' does not conform to valid namespace characters.`;
      }
    } else if (check.id === "payload_integrity") {
      if (msg.payload !== void 0 && msg.payload !== null) {
        passed = true;
      } else {
        reason = "Payload is null or undefined.";
      }
    } else if (check.id === "ttl_bounds") {
      const ttl = msg.ttl;
      if (typeof ttl === "number" && ttl >= 0) {
        passed = true;
      } else {
        reason = `TTL '${ttl}' must be a non-negative integer.`;
      }
    } else if (check.id === "header_types") {
      const retry = msg.retryCount;
      const seq = msg.seq;
      if (typeof retry === "number" && retry >= 0 && typeof seq === "number") {
        passed = true;
      } else {
        reason = "retryCount and seq must be non-negative integers.";
      }
    }
    if (passed) {
      score += check.weight;
    } else {
      violations.push({
        check_id: check.id,
        name: check.name,
        weight: check.weight,
        mechanical: check.mechanical,
        reason
      });
    }
  }
  return {
    score,
    passing_threshold: rubric.passing_threshold,
    passed: score >= rubric.passing_threshold,
    violations
  };
}
function repairEnvelope(msg, rubric = DEFAULT_RUBRIC, maxRounds = 3) {
  const cur = JSON.parse(JSON.stringify(msg));
  const roundsLog = [];
  for (let round = 1; round <= maxRounds; round++) {
    const v = verifyEnvelope(cur, rubric);
    const repairs = [];
    if (v.passed) {
      roundsLog.push({
        round,
        timestamp: Date.now(),
        score: v.score,
        status: "passed",
        repairs
      });
      break;
    }
    const mechanical = v.violations.filter((vio) => vio.mechanical);
    const nonMechanical = v.violations.filter((vio) => !vio.mechanical);
    if (mechanical.length === 0 && nonMechanical.length > 0) {
      roundsLog.push({
        round,
        timestamp: Date.now(),
        score: v.score,
        status: "unresolved_non_mechanical",
        non_mechanical_violations: nonMechanical
      });
      break;
    }
    for (const vio of mechanical) {
      if (vio.check_id === "envelope_structure") {
        if (!cur.id) {
          cur.id = `zeroq_${Math.random().toString(36).slice(2, 11)}`;
          repairs.push("generated_missing_id");
        }
        if (!cur.timestamp || typeof cur.timestamp !== "number" || cur.timestamp <= 0) {
          cur.timestamp = Date.now();
          repairs.push("set_current_timestamp");
        }
      } else if (vio.check_id === "ttl_bounds") {
        cur.ttl = 6e4;
        repairs.push("defaulted_missing_ttl");
      } else if (vio.check_id === "header_types") {
        if (typeof cur.retryCount !== "number" || cur.retryCount < 0) {
          cur.retryCount = 0;
          repairs.push("reset_negative_retryCount");
        }
        if (typeof cur.seq !== "number") {
          cur.seq = 0;
          repairs.push("initialized_seq_to_zero");
        }
      }
    }
    roundsLog.push({
      round,
      timestamp: Date.now(),
      score: v.score,
      status: "repaired",
      repairs
    });
  }
  const finalV = verifyEnvelope(cur, rubric);
  return {
    rounds: roundsLog.length,
    initial_score: roundsLog.length > 0 ? roundsLog[0].score : finalV.score,
    final_score: finalV.score,
    passed: finalV.passed,
    message: cur,
    rounds_log: roundsLog,
    unresolved: finalV.violations
  };
}

// src/lakehouse-medallion.ts
function computeDeterministicHash(content) {
  let h1 = 3735928559 ^ 0;
  let h2 = 1103547991 ^ 0;
  for (let i = 0; i < content.length; i++) {
    const ch = content.charCodeAt(i);
    h1 = Math.imul(h1 ^ ch, 2654435761);
    h2 = Math.imul(h2 ^ ch, 1597334677);
  }
  h1 = Math.imul(h1 ^ h1 >>> 16, 2246822507) ^ Math.imul(h2 ^ h2 >>> 13, 3266489909);
  h2 = Math.imul(h2 ^ h2 >>> 16, 2246822507) ^ Math.imul(h1 ^ h1 >>> 13, 3266489909);
  return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(16).padStart(16, "0");
}
function formatPartitionDate(ts, strategy) {
  const d = new Date(ts);
  const yyyy = d.getUTCFullYear();
  const mm = String(d.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(d.getUTCDate()).padStart(2, "0");
  if (strategy === "hourly") {
    return `${yyyy}-${mm}-${dd}T${String(d.getUTCHours()).padStart(2, "0")}:00:00Z`;
  }
  return `${yyyy}-${mm}-${dd}`;
}
function computeStateHash(payload) {
  const sortedKeys = Object.keys(payload).sort();
  const sortedObj = {};
  for (const k of sortedKeys) sortedObj[k] = payload[k];
  return computeDeterministicHash(JSON.stringify(sortedObj));
}
function resolveTimestampIso(payload, fallbackTs, tsField) {
  if (tsField && tsField in payload) {
    const val = payload[tsField];
    if (typeof val === "number" && Number.isFinite(val)) return new Date(val).toISOString();
    if (typeof val === "string" && !isNaN(Date.parse(val))) return new Date(val).toISOString();
  }
  return new Date(fallbackTs).toISOString();
}
function processMedallionStream(messages, options, existingDimensions) {
  if (!options || typeof options !== "object" || typeof options.businessKeyField !== "string" || !options.businessKeyField.trim()) {
    throw new TypeError("MedallionStreamOptions requires a valid string businessKeyField");
  }
  if (!Array.isArray(messages)) {
    throw new TypeError("messages parameter must be an array of Message objects");
  }
  const strategy = options.partitionStrategy || "daily";
  const silverRecords = [];
  const quarantineRecords = [];
  let bronzeCount = 0;
  for (const msg of messages) {
    if (!msg || typeof msg !== "object" || typeof msg.id !== "string") {
      quarantineRecords.push({
        message_id: msg && typeof msg === "object" && typeof msg.id === "string" ? msg.id : "unknown",
        reason: "malformed_message_envelope",
        timestamp: Date.now(),
        raw_payload: msg
      });
      continue;
    }
    bronzeCount++;
    const msgTs = typeof msg.timestamp === "number" && Number.isFinite(msg.timestamp) ? msg.timestamp : Date.now();
    const partitionKey = formatPartitionDate(msgTs, strategy);
    if (!msg.payload || typeof msg.payload !== "object" || Array.isArray(msg.payload)) {
      quarantineRecords.push({ message_id: msg.id, reason: "invalid_payload_object", timestamp: msgTs, raw_payload: msg.payload });
      continue;
    }
    const payload = msg.payload;
    const rawBusinessKey = payload[options.businessKeyField];
    if (rawBusinessKey === void 0 || rawBusinessKey === null || String(rawBusinessKey).trim() === "") {
      quarantineRecords.push({ message_id: msg.id, reason: `missing_business_key_${options.businessKeyField}`, timestamp: msgTs, raw_payload: payload });
      continue;
    }
    if (Array.isArray(options.requiredFields)) {
      const missing = options.requiredFields.find((req) => !(req in payload) || payload[req] === void 0 || payload[req] === null);
      if (missing) {
        quarantineRecords.push({ message_id: msg.id, reason: `missing_required_field_${missing}`, timestamp: msgTs, raw_payload: payload });
        continue;
      }
    }
    silverRecords.push({ _record_id: msg.id, _business_key: String(rawBusinessKey), _partition_key: partitionKey, _processed_at: Date.now(), data: { ...payload } });
  }
  const dimensionsByEntity = /* @__PURE__ */ new Map();
  if (Array.isArray(existingDimensions)) {
    for (const dim of existingDimensions) {
      const arr = dimensionsByEntity.get(dim._business_key) || [];
      arr.push({ ...dim });
      dimensionsByEntity.set(dim._business_key, arr);
    }
  }
  for (const silver of silverRecords) {
    const bKey = silver._business_key;
    const entityDims = dimensionsByEntity.get(bKey) || [];
    const stateHash = computeStateHash(silver.data);
    const effectiveFrom = resolveTimestampIso(silver.data, silver._processed_at, options.timestampField);
    const activeIdx = entityDims.findIndex((d) => d._is_current);
    if (activeIdx >= 0) {
      const activeDim = entityDims[activeIdx];
      if (activeDim._state_hash === stateHash) continue;
      activeDim._effective_to = effectiveFrom;
      activeDim._is_current = false;
      const surrogateKey = computeDeterministicHash(`${bKey}:${effectiveFrom}:${stateHash}`);
      entityDims.push({ _surrogate_key: surrogateKey, _business_key: bKey, _effective_from: effectiveFrom, _effective_to: null, _is_current: true, _version: activeDim._version + 1, _state_hash: stateHash, data: { ...silver.data } });
    } else {
      const surrogateKey = computeDeterministicHash(`${bKey}:${effectiveFrom}:${stateHash}`);
      entityDims.push({ _surrogate_key: surrogateKey, _business_key: bKey, _effective_from: effectiveFrom, _effective_to: null, _is_current: true, _version: 1, _state_hash: stateHash, data: { ...silver.data } });
    }
    dimensionsByEntity.set(bKey, entityDims);
  }
  const allDimensions = [];
  for (const dims of dimensionsByEntity.values()) allDimensions.push(...dims);
  return { bronze_count: bronzeCount, silver_records: silverRecords, gold_scd2_records: allDimensions, quarantine_records: quarantineRecords };
}

// src/partition-compactor.ts
function compactMedallionBatch(messages, options, checkpoint) {
  const t0 = performance.now();
  if (!Array.isArray(messages)) {
    throw new TypeError("messages parameter must be an array of Message objects");
  }
  if (!options || typeof options !== "object" || typeof options.businessKeyField !== "string" || !options.businessKeyField.trim()) {
    throw new TypeError("CompactionOptions requires a valid non-empty businessKeyField");
  }
  const strategy = options.partitionStrategy || "daily";
  if (strategy !== "daily" && strategy !== "hourly") {
    throw new TypeError(`Unsupported partitionStrategy '${String(strategy)}' (use 'daily' or 'hourly')`);
  }
  if (options.maxLateMs !== void 0 && (!Number.isFinite(options.maxLateMs) || options.maxLateMs < 0)) {
    throw new RangeError("maxLateMs must be a non-negative finite number");
  }
  if (options.watermarkMs !== void 0 && (!Number.isFinite(options.watermarkMs) || options.watermarkMs < 0)) {
    throw new RangeError("watermarkMs must be a non-negative finite number");
  }
  let highWatermarkMs = checkpoint?.highWatermarkMs ?? 0;
  if (options.watermarkMs !== void 0) {
    highWatermarkMs = Math.max(highWatermarkMs, options.watermarkMs);
  } else {
    for (const msg of messages) {
      if (msg && typeof msg === "object" && typeof msg.timestamp === "number" && Number.isFinite(msg.timestamp) && msg.timestamp > 0) {
        highWatermarkMs = Math.max(highWatermarkMs, msg.timestamp);
      }
    }
  }
  const seenIds = new Set(checkpoint?.seenMessageIds ?? []);
  const minAllowedTs = options.maxLateMs !== void 0 ? highWatermarkMs - options.maxLateMs : -Infinity;
  const rejected = [];
  const candidates = [];
  let duplicatesDropped = 0;
  let watermarkRejected = 0;
  let schemaQuarantined = 0;
  for (let i = 0; i < messages.length; i++) {
    const msg = messages[i];
    if (!msg || typeof msg !== "object" || Array.isArray(msg) || typeof msg.id !== "string" || !msg.id.trim()) {
      schemaQuarantined++;
      rejected.push({ message_id: `idx_${i}`, reason: "malformed_message_envelope", timestamp: Date.now(), raw_payload: msg, stage: "schema" });
      continue;
    }
    if (seenIds.has(msg.id)) {
      duplicatesDropped++;
      rejected.push({ message_id: msg.id, reason: "duplicate_message_id", timestamp: typeof msg.timestamp === "number" ? msg.timestamp : Date.now(), raw_payload: msg.payload, stage: "dedup" });
      continue;
    }
    seenIds.add(msg.id);
    const ts = typeof msg.timestamp === "number" && Number.isFinite(msg.timestamp) ? msg.timestamp : NaN;
    if (options.maxLateMs !== void 0 && (!Number.isFinite(ts) || ts < minAllowedTs)) {
      watermarkRejected++;
      rejected.push({ message_id: msg.id, reason: "stale_watermark", timestamp: Number.isFinite(ts) ? ts : 0, raw_payload: msg.payload, stage: "watermark" });
      continue;
    }
    if (options.numericBounds && msg.payload && typeof msg.payload === "object" && !Array.isArray(msg.payload)) {
      const payload = msg.payload;
      const badField = Object.entries(options.numericBounds).find(([field, b]) => {
        const val = payload[field];
        if (typeof val !== "number" || !Number.isFinite(val)) return true;
        if (b.min !== void 0 && val < b.min) return true;
        return b.max !== void 0 && val > b.max;
      });
      if (badField) {
        schemaQuarantined++;
        rejected.push({ message_id: msg.id, reason: `out_of_bounds_${badField[0]}`, timestamp: Number.isFinite(ts) ? ts : Date.now(), raw_payload: msg.payload, stage: "bounds" });
        continue;
      }
    }
    candidates.push(msg);
  }
  const medallion = processMedallionStream(candidates, { ...options, partitionStrategy: strategy }, checkpoint?.goldDimensions);
  for (const q of medallion.quarantine_records) {
    schemaQuarantined++;
    rejected.push({ ...q, stage: "schema" });
  }
  const partitions = {};
  const sortedKeys = Array.from(new Set(medallion.silver_records.map((r) => r._partition_key))).sort();
  for (const k of sortedKeys) partitions[k] = [];
  for (const rec of medallion.silver_records) partitions[rec._partition_key].push(rec);
  const rowsIn = messages.length;
  const rowsOut = medallion.silver_records.length;
  const rowsRejected = rejected.length;
  return {
    rowsIn,
    rowsOut,
    rowsRejected,
    duplicatesDropped,
    watermarkRejected,
    schemaQuarantined,
    conservationOk: rowsIn === rowsOut + rowsRejected,
    elapsedMs: Math.round((performance.now() - t0) * 1e3) / 1e3,
    highWatermarkMs,
    partitions,
    goldDimensions: medallion.gold_scd2_records,
    rejected,
    checkpoint: { seenMessageIds: Array.from(seenIds), highWatermarkMs, goldDimensions: medallion.gold_scd2_records }
  };
}

// src/mlops-registry.ts
var MlopsRegistryError = class extends Error {
  constructor(code, message) {
    super(`[${code}] ${message}`);
    this.code = code;
    this.name = "MlopsRegistryError";
  }
  code;
};
function hexDigest(input) {
  let h1 = 2166136261;
  let h2 = 16777619;
  for (let i = 0; i < input.length; i += 1) {
    const ch = input.charCodeAt(i);
    h1 ^= ch;
    h1 = Math.imul(h1, 16777619) >>> 0;
    h2 ^= ch + i;
    h2 = Math.imul(h2, 2246822507) >>> 0;
  }
  return `${h1.toString(16).padStart(8, "0")}${h2.toString(16).padStart(8, "0")}`;
}
function assertProbability(val, name) {
  if (!Number.isFinite(val) || val < 0 || val > 1) {
    throw new MlopsRegistryError("INVALID_METRIC", `${name} must be within [0, 1]`);
  }
}
function validatePolicy(policy) {
  if (!policy || typeof policy !== "object") {
    throw new MlopsRegistryError("INVALID_POLICY", "PromotionPolicy is required");
  }
  assertProbability(policy.minAccuracy, "minAccuracy");
  assertProbability(policy.maxDisparity, "maxDisparity");
  if (!Number.isFinite(policy.maxP95LatencyMs) || policy.maxP95LatencyMs <= 0) {
    throw new MlopsRegistryError("INVALID_POLICY", "maxP95LatencyMs must be > 0");
  }
  if (!Number.isFinite(policy.maxPsiDrift) || policy.maxPsiDrift < 0) {
    throw new MlopsRegistryError("INVALID_POLICY", "maxPsiDrift must be >= 0");
  }
}
function validateRun(run) {
  if (!run || !run.runId?.trim() || !run.modelName?.trim() || !run.artifactDigest?.trim()) {
    throw new MlopsRegistryError("EMPTY_INPUT", "runId, modelName, and artifactDigest must be non-empty");
  }
  if (!run.dataset || !run.dataset.datasetId?.trim() || !run.dataset.snapshotHash?.trim() || run.dataset.rowCount < 1) {
    throw new MlopsRegistryError("MALFORMED_DATASET", "datasetId, snapshotHash, and rowCount >= 1 are required");
  }
  assertProbability(run.metrics.accuracy, "accuracy");
  assertProbability(run.metrics.maxGroupDisparity, "maxGroupDisparity");
  if (!Number.isFinite(run.metrics.p95LatencyMs) || run.metrics.p95LatencyMs < 0) {
    throw new MlopsRegistryError("INVALID_METRIC", "p95LatencyMs must be >= 0");
  }
}
function passesGovernance(run, policy) {
  const failures = [];
  if (run.metrics.accuracy < policy.minAccuracy) failures.push("accuracy below minAccuracy");
  if (run.metrics.p95LatencyMs > policy.maxP95LatencyMs) failures.push("p95LatencyMs exceeds ceiling");
  if (run.metrics.maxGroupDisparity > policy.maxDisparity) failures.push("maxGroupDisparity exceeds ceiling");
  return failures;
}
var ModelLineageRegistry = class {
  constructor(policy) {
    this.policy = policy;
    validatePolicy(policy);
  }
  policy;
  entries = /* @__PURE__ */ new Map();
  registerExperiment(run) {
    validateRun(run);
    const list = this.entries.get(run.modelName) ?? [];
    if (list.some((e) => e.run.runId === run.runId)) {
      throw new MlopsRegistryError("DUPLICATE_RUN", `Duplicate runId "${run.runId}" for model "${run.modelName}"`);
    }
    const entry = {
      modelName: run.modelName,
      version: list.length + 1,
      stage: "candidate",
      run,
      promotedAtMs: 0
    };
    list.push(entry);
    this.entries.set(run.modelName, list);
    return { ...entry };
  }
  getEntry(modelName, version) {
    const list = this.entries.get(modelName) ?? [];
    const found = list.find((e) => e.version === version);
    if (!found) {
      throw new MlopsRegistryError("NOT_FOUND", `Model "${modelName}" version ${version} not found`);
    }
    return { ...found };
  }
  promoteModel(modelName, version, targetStage, nowMs = Date.now()) {
    const list = this.entries.get(modelName) ?? [];
    const idx = list.findIndex((e) => e.version === version);
    if (idx < 0) {
      throw new MlopsRegistryError("NOT_FOUND", `Model "${modelName}" version ${version} not found`);
    }
    const target = list[idx];
    const failures = passesGovernance(target.run, this.policy);
    if (failures.length > 0) {
      throw new MlopsRegistryError("PROMOTION_REJECTED", `Governance gate failed: ${failures.join("; ")}`);
    }
    if (targetStage === "production") {
      for (let i = 0; i < list.length; i += 1) {
        if (list[i].stage === "production" && list[i].version !== version) {
          list[i] = { ...list[i], stage: "archived" };
        }
      }
    }
    const updated = { ...target, stage: targetStage, promotedAtMs: nowMs };
    list[idx] = updated;
    return { ...updated };
  }
  evaluateDriftAndTrigger(modelName, observation, triggerSink) {
    const list = this.entries.get(modelName) ?? [];
    const active = list.find((e) => e.stage === "production");
    if (!active) {
      throw new MlopsRegistryError("NO_PRODUCTION_MODEL", `No active production model for "${modelName}"`);
    }
    assertProbability(observation.observedAccuracy, "observedAccuracy");
    if (!Number.isFinite(observation.psiScore) || observation.psiScore < 0 || !Number.isFinite(observation.observedP95LatencyMs) || observation.observedP95LatencyMs < 0) {
      throw new MlopsRegistryError("INVALID_METRIC", "Invalid drift or latency observation");
    }
    const reasons = [];
    if (observation.psiScore > this.policy.maxPsiDrift) reasons.push(`PSI ${observation.psiScore} > ${this.policy.maxPsiDrift}`);
    if (observation.observedAccuracy < this.policy.minAccuracy) reasons.push(`Accuracy ${observation.observedAccuracy} < ${this.policy.minAccuracy}`);
    if (observation.observedP95LatencyMs > this.policy.maxP95LatencyMs) reasons.push(`p95 latency ${observation.observedP95LatencyMs}ms > ${this.policy.maxP95LatencyMs}ms`);
    const shouldRetrain = reasons.length > 0;
    const severity = reasons.length >= 2 ? "critical" : shouldRetrain ? "warning" : "none";
    const auditHash = hexDigest(`${modelName}:v${active.version}:${active.run.dataset.snapshotHash}:${reasons.join("|")}`);
    if (shouldRetrain && triggerSink) {
      try {
        triggerSink({ modelName, version: active.version, reasons, auditHash });
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new MlopsRegistryError("SINK_FAILED", `Retraining trigger sink failed: ${msg}`);
      }
    }
    return { shouldRetrain, reasons, severity, auditHash };
  }
};
function evaluateModelSuite(runs, policy) {
  validatePolicy(policy);
  if (!Array.isArray(runs) || runs.length === 0) {
    throw new MlopsRegistryError("EMPTY_INPUT", "runs must contain at least one ExperimentRun");
  }
  const decisions = runs.map((run) => {
    validateRun(run);
    return passesGovernance(run, policy).length === 0;
  });
  const promotedCount = decisions.filter(Boolean).length;
  return {
    total: runs.length,
    promotedCount,
    passRate: Number((promotedCount / runs.length).toFixed(4)),
    decisions,
    suiteDigest: hexDigest(runs.map((r, i) => `${r.runId}:${decisions[i]}`).join("|"))
  };
}

// src/platform-preflight.ts
var VALID_ENVS = /* @__PURE__ */ new Set(["dev", "staging", "prod", "hybrid"]);
var VALID_IAC = /* @__PURE__ */ new Set(["bicep", "terraform", "arm", "hybrid"]);
var STRICT_ENVS = /* @__PURE__ */ new Set(["prod", "hybrid"]);
var SECRET_REF_RE = /^(@Microsoft\.KeyVault\(|kv:\/\/|secretsmanager:\/\/|gsm:\/\/|\$\{\{\s*secrets\.)/i;
var TLS_OK_RE = /^1\.[23]$/;
function auditDeploymentBundle(bundle) {
  const t0 = performance.now();
  if (!bundle || typeof bundle !== "object" || Array.isArray(bundle)) {
    throw new TypeError("DeploymentBundleSpec must be a non-null object");
  }
  if (!VALID_ENVS.has(bundle.environment)) {
    throw new TypeError(`Unsupported environment '${String(bundle.environment)}' (expected dev | staging | prod | hybrid)`);
  }
  if (!VALID_IAC.has(bundle.iacProvider)) {
    throw new TypeError(`Unsupported iacProvider '${String(bundle.iacProvider)}' (expected bicep | terraform | arm | hybrid)`);
  }
  if (!bundle.pipeline || typeof bundle.pipeline !== "object") {
    throw new TypeError("DeploymentBundleSpec requires a pipeline policy object");
  }
  if (!Array.isArray(bundle.resources)) {
    throw new TypeError("DeploymentBundleSpec.resources must be an array");
  }
  const findings = [];
  const totalControls = 6;
  if (bundle.resources.length === 0) {
    findings.push({
      controlId: "resource_inventory_nonempty",
      severity: "high",
      resource: "bundle.resources",
      message: "deployment bundle declares zero cloud/on-prem resources",
      runbookAction: "Export compiled IaC resources (bicep build / terraform show -json) before running preflight."
    });
  }
  for (const res of bundle.resources) {
    if (!res || typeof res !== "object" || typeof res.name !== "string" || !res.name.trim()) {
      throw new TypeError("Each resource entry must be an object with a non-empty string name");
    }
    const tls = res.tlsMinVersion ?? "";
    if (!TLS_OK_RE.test(tls)) {
      findings.push({
        controlId: "tls_min_version",
        severity: "high",
        resource: res.name,
        message: `TLS minimum version '${tls || "unset"}' is below 1.2`,
        runbookAction: `Set minTlsVersion to '1.2' or '1.3' on '${res.name}' in IaC templates.`
      });
    }
    if (STRICT_ENVS.has(bundle.environment) && res.publicNetworkAccess === "Enabled" && !res.privateEndpoint) {
      findings.push({
        controlId: "network_boundary_exposure",
        severity: "critical",
        resource: res.name,
        message: `${bundle.environment} resource '${res.name}' exposes publicNetworkAccess without a private endpoint`,
        runbookAction: `Disable publicNetworkAccess and attach Private Link / VNet integration for '${res.name}'.`
      });
    }
    if (bundle.environment !== "dev" && res.managedIdentity !== true) {
      findings.push({
        controlId: "managed_identity_auth",
        severity: "high",
        resource: res.name,
        message: `resource '${res.name}' lacks system/user-assigned Managed Identity in ${bundle.environment}`,
        runbookAction: `Enable identity.type='SystemAssigned' and assign least-privilege RBAC roles to '${res.name}'.`
      });
    }
    if (res.secrets && typeof res.secrets === "object") {
      for (const [k, v] of Object.entries(res.secrets)) {
        if (typeof v === "string" && v.trim() !== "" && !SECRET_REF_RE.test(v.trim())) {
          findings.push({
            controlId: "plaintext_secret_leak",
            severity: "critical",
            resource: `${res.name}.${k}`,
            message: `secret parameter '${k}' on '${res.name}' holds a literal value instead of a vault reference`,
            runbookAction: `Move '${k}' to Key Vault / secret manager and reference via @Microsoft.KeyVault(...) or secrets.*`
          });
        }
      }
    }
  }
  const p = bundle.pipeline;
  const needProdGates = STRICT_ENVS.has(bundle.environment);
  if (!p.testsEnabled || needProdGates && (!p.approvalGateRequired || !p.artifactSigned)) {
    findings.push({
      controlId: "pipeline_delivery_controls",
      severity: "high",
      resource: `pipeline:${p.ciProvider || "unknown"}`,
      message: `${bundle.environment} pipeline missing required tests, approval gate, or signed artifact control`,
      runbookAction: "Enable automated CI tests, manual environment approval gate, and signed artifact provenance in workflow."
    });
  }
  const failedControls = new Set(findings.map((f) => f.controlId));
  const score = Math.max(0, Math.round((totalControls - failedControls.size) / totalControls * 100));
  const runbookSummary = Array.from(new Set(findings.map((f) => f.runbookAction)));
  const elapsedMs = Number((performance.now() - t0).toFixed(3));
  return {
    passed: findings.length === 0,
    score,
    environment: bundle.environment,
    iacProvider: bundle.iacProvider,
    resourcesChecked: bundle.resources.length,
    controlsEvaluated: totalControls,
    findings,
    runbookSummary,
    elapsedMs
  };
}

// src/controlled-release.ts
var VALID_LAYERS = /* @__PURE__ */ new Set(["os", "network", "database", "security", "app"]);
var ControlledReleaseError = class extends Error {
  constructor(message) {
    super(message);
    this.name = "ControlledReleaseError";
  }
};
function validateSpec(spec) {
  if (!spec || typeof spec !== "object" || Array.isArray(spec)) {
    throw new ControlledReleaseError("Release manifest must be a non-null JSON object");
  }
  if (typeof spec.releaseId !== "string" || !spec.releaseId.trim()) {
    throw new ControlledReleaseError("releaseId must be a non-empty string");
  }
  const timeoutMs = spec.timeoutMs === void 0 ? 5e3 : spec.timeoutMs;
  if (typeof timeoutMs !== "number" || !Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    throw new ControlledReleaseError(`timeoutMs must be a positive number (got ${String(timeoutMs)})`);
  }
  if (!Array.isArray(spec.steps) || spec.steps.length === 0) {
    throw new ControlledReleaseError("steps must be a non-empty array of stack checks");
  }
  for (const step of spec.steps) {
    if (!step || typeof step !== "object") {
      throw new ControlledReleaseError("Each release step must be an object");
    }
    if (typeof step.id !== "string" || !step.id.trim()) {
      throw new ControlledReleaseError("Every step must have a non-empty string id");
    }
    if (!VALID_LAYERS.has(step.layer)) {
      throw new ControlledReleaseError(
        `Invalid layer '${String(step.layer)}' on step '${step.id}' (expected os, network, database, security, or app)`
      );
    }
    if (typeof step.maxLatencyMs !== "number" || !Number.isFinite(step.maxLatencyMs) || step.maxLatencyMs <= 0) {
      throw new ControlledReleaseError(
        `Step '${step.id}' maxLatencyMs must be > 0 (got ${String(step.maxLatencyMs)})`
      );
    }
  }
  return timeoutMs;
}
async function runWithTimeout(probe, timeoutMs) {
  let timer;
  try {
    return await Promise.race([
      Promise.resolve().then(() => probe()),
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Probe timed out after ${timeoutMs}ms`)),
          timeoutMs
        );
      })
    ]);
  } finally {
    if (timer !== void 0) clearTimeout(timer);
  }
}
async function verifyControlledRelease(spec, probes = {}) {
  const timeoutMs = validateSpec(spec);
  const startMs = performance.now();
  const results = [];
  for (const step of spec.steps) {
    const probe = probes[step.id];
    if (!probe) {
      results.push({
        id: step.id,
        layer: step.layer,
        name: step.name,
        status: "failed",
        latencyMs: 0,
        reason: `Missing diagnostic probe for step '${step.id}'`
      });
      continue;
    }
    const stepStartMs = performance.now();
    try {
      const outcome = await runWithTimeout(probe, timeoutMs);
      const measuredMs = typeof outcome.latencyMs === "number" && Number.isFinite(outcome.latencyMs) && outcome.latencyMs >= 0 ? outcome.latencyMs : performance.now() - stepStartMs;
      if (!outcome || !outcome.ok) {
        results.push({
          id: step.id,
          layer: step.layer,
          name: step.name,
          status: "failed",
          latencyMs: Number(measuredMs.toFixed(3)),
          reason: outcome?.detail || `Check '${step.id}' reported unhealthy`
        });
      } else if (measuredMs > step.maxLatencyMs) {
        results.push({
          id: step.id,
          layer: step.layer,
          name: step.name,
          status: "failed",
          latencyMs: Number(measuredMs.toFixed(3)),
          reason: `Latency ${measuredMs}ms exceeded maxLatencyMs (${step.maxLatencyMs}ms)`
        });
      } else {
        results.push({
          id: step.id,
          layer: step.layer,
          name: step.name,
          status: "passed",
          latencyMs: Number(measuredMs.toFixed(3)),
          reason: outcome.detail || "ok"
        });
      }
    } catch (err) {
      results.push({
        id: step.id,
        layer: step.layer,
        name: step.name,
        status: "failed",
        latencyMs: Number((performance.now() - stepStartMs).toFixed(3)),
        reason: err instanceof Error ? err.message : String(err)
      });
    }
  }
  const stepsIn = spec.steps.length;
  const stepsPassed = results.filter((r) => r.status === "passed").length;
  const stepsFailed = results.length - stepsPassed;
  const elapsedMs = Number((performance.now() - startMs).toFixed(3));
  return {
    releaseId: spec.releaseId.trim(),
    passed: stepsFailed === 0,
    rollbackRecommended: stepsFailed > 0,
    stepsIn,
    stepsPassed,
    stepsFailed,
    conservationOk: stepsPassed + stepsFailed === stepsIn,
    elapsedMs,
    results
  };
}

// src/ai-eval-comparator.ts
var EvalComparatorError = class extends Error {
  constructor(message) {
    super(message);
    this.name = "EvalComparatorError";
  }
};
var SECRET_RE = /(sk-[A-Za-z0-9_-]{6,}|(?:api_key|token|secret)=[^\s,;]+)/gi;
function redact(value) {
  return value.replace(SECRET_RE, "[REDACTED]");
}
function assertNonEmptyName(value, label) {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new EvalComparatorError(`${label} must be a non-empty string`);
  }
}
function assertSla(sla) {
  if (!sla || typeof sla !== "object") throw new EvalComparatorError("SLA configuration is required");
  if (!Number.isFinite(sla.minQualityScore) || sla.minQualityScore < 0 || sla.minQualityScore > 1) {
    throw new EvalComparatorError("minQualityScore must be within [0, 1]");
  }
  if (!Number.isFinite(sla.maxP95LatencyMs) || sla.maxP95LatencyMs <= 0) {
    throw new EvalComparatorError("maxP95LatencyMs must be > 0");
  }
  if (!Number.isFinite(sla.maxCostPer1kUsd) || sla.maxCostPer1kUsd < 0) {
    throw new EvalComparatorError("maxCostPer1kUsd must be >= 0");
  }
}
function assertSuite(cases, label) {
  if (!Array.isArray(cases) || cases.length === 0) {
    throw new EvalComparatorError(`${label} suite must be non-empty`);
  }
  for (const item of cases) {
    assertNonEmptyName(item?.caseId, "caseId");
    if (!Number.isFinite(item.qualityScore) || item.qualityScore < 0 || item.qualityScore > 1) {
      throw new EvalComparatorError(`Invalid qualityScore for ${item.caseId}`);
    }
    if (!Number.isFinite(item.p95LatencyMs) || item.p95LatencyMs < 0) {
      throw new EvalComparatorError(`Invalid p95LatencyMs for ${item.caseId}`);
    }
    if (!Number.isFinite(item.costPer1kUsd) || item.costPer1kUsd < 0) {
      throw new EvalComparatorError(`Invalid costPer1kUsd for ${item.caseId}`);
    }
  }
}
function meetsSla(item, sla) {
  const govOk = sla.requireGovernancePass ? item.governancePassed === true : true;
  return item.qualityScore >= sla.minQualityScore && item.p95LatencyMs <= sla.maxP95LatencyMs && item.costPer1kUsd <= sla.maxCostPer1kUsd && govOk;
}
function compareAiArchitectures(candidateName, candidateCases, baselineName, baselineCases, sla, opts) {
  assertNonEmptyName(candidateName, "candidateName");
  assertNonEmptyName(baselineName, "baselineName");
  assertSla(sla);
  assertSuite(candidateCases, candidateName);
  assertSuite(baselineCases, baselineName);
  if (candidateCases.length !== baselineCases.length) {
    throw new EvalComparatorError(`Case mismatch: ${candidateCases.length} vs ${baselineCases.length}`);
  }
  const byId = new Map(baselineCases.map((c) => [c.caseId, c]));
  let candPass = 0;
  let basePass = 0;
  let candGovFail = 0;
  let baseGovFail = 0;
  let candQualSum = 0;
  let baseQualSum = 0;
  let candLatSum = 0;
  let baseLatSum = 0;
  let candCostSum = 0;
  let baseCostSum = 0;
  const sanitizedNotes = [];
  for (const cand of candidateCases) {
    const base = byId.get(cand.caseId);
    if (!base) throw new EvalComparatorError(`Case mismatch: missing baseline for ${cand.caseId}`);
    if (meetsSla(cand, sla)) candPass++;
    if (meetsSla(base, sla)) basePass++;
    if (!cand.governancePassed) candGovFail++;
    if (!base.governancePassed) baseGovFail++;
    candQualSum += cand.qualityScore;
    baseQualSum += base.qualityScore;
    candLatSum += cand.p95LatencyMs;
    baseLatSum += base.p95LatencyMs;
    candCostSum += cand.costPer1kUsd;
    baseCostSum += base.costPer1kUsd;
    if (cand.note) sanitizedNotes.push(redact(cand.note));
    if (base.note) sanitizedNotes.push(redact(base.note));
  }
  const n = candidateCases.length;
  const candidatePassRate = candPass / n;
  const baselinePassRate = basePass / n;
  const winner = candPass === basePass ? "tie" : candPass > basePass ? candidateName : baselineName;
  const latencyReductionPct = baseLatSum === 0 ? 0 : (baseLatSum - candLatSum) / baseLatSum * 100;
  const costDeltaPct = baseCostSum === 0 ? 0 : (candCostSum - baseCostSum) / baseCostSum * 100;
  const report = {
    candidateName,
    baselineName,
    winner,
    candidatePassRate,
    baselinePassRate,
    governanceFailures: { candidate: candGovFail, baseline: baseGovFail },
    qualityDelta: (candQualSum - baseQualSum) / n,
    latencyReductionPct,
    costDeltaPct,
    sanitizedNotes
  };
  if (opts?.onReport) {
    try {
      opts.onReport(report);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new EvalComparatorError(`Callback failed: ${msg}`);
    }
  }
  return report;
}
function runComparatorEvalSuite(benchCases, candidateName, baselineName, sla) {
  if (!Array.isArray(benchCases) || benchCases.length === 0) {
    throw new EvalComparatorError("benchCases must be non-empty");
  }
  let qualityOnlyMatched = 0;
  let governedMatched = 0;
  for (const item of benchCases) {
    const rep = compareAiArchitectures(candidateName, [item.candidate], baselineName, [item.baseline], sla);
    if (rep.winner === item.expectedWinner) governedMatched++;
    const cPass = item.candidate.qualityScore >= sla.minQualityScore;
    const bPass = item.baseline.qualityScore >= sla.minQualityScore;
    const naiveWinner = cPass === bPass ? "tie" : cPass ? candidateName : baselineName;
    if (naiveWinner === item.expectedWinner) qualityOnlyMatched++;
  }
  return { totalCases: benchCases.length, qualityOnlyMatched, governedMatched };
}

// src/mission-payload-pipeline.ts
var MissionPipelineError = class extends Error {
  constructor(message) {
    super(message);
    this.name = "MissionPipelineError";
  }
};
var MissionBackpressureError = class extends MissionPipelineError {
  constructor(message) {
    super(message);
    this.name = "MissionBackpressureError";
  }
};
var MissionSinkError = class extends MissionPipelineError {
  syncDigest;
  constructor(message, syncDigest) {
    super(message);
    this.name = "MissionSinkError";
    this.syncDigest = syncDigest;
  }
};
var ALL_MODALITIES = /* @__PURE__ */ new Set(["sonar", "optical", "acoustic_pos", "nav_log"]);
var SHA256_RX = /^[a-f0-9]{64}$/i;
function stripSecrets(text) {
  return text.replace(/\bBearer\s+[A-Za-z0-9._-]+/gi, "Bearer [REDACTED]").replace(/\b(?:sk|tok|key)-[A-Za-z0-9._-]{6,}/gi, "[REDACTED]");
}
function validatePolicy2(policy) {
  if (!policy || typeof policy !== "object") throw new MissionPipelineError("MissionPipelinePolicy object is required");
  if (!Number.isFinite(policy.maxDriftMs) || policy.maxDriftMs < 0) throw new MissionPipelineError("maxDriftMs must be >= 0");
  if (!Number.isFinite(policy.maxLatencyMs) || policy.maxLatencyMs <= 0) throw new MissionPipelineError("maxLatencyMs must be > 0");
  if (!Number.isInteger(policy.maxBufferFrames) || policy.maxBufferFrames < 1) throw new MissionPipelineError("maxBufferFrames must be >= 1");
  if (!Number.isInteger(policy.maxFrameBytes) || policy.maxFrameBytes < 1) throw new MissionPipelineError("maxFrameBytes must be >= 1");
  const allowed = policy.allowedModalities ? new Set(policy.allowedModalities) : ALL_MODALITIES;
  if (allowed.size === 0 || [...allowed].some((m) => !ALL_MODALITIES.has(m))) {
    throw new MissionPipelineError("allowedModalities contains an unsupported sensor modality");
  }
  return allowed;
}
async function sha256Hex(payload) {
  const digest = await globalThis.crypto.subtle.digest("SHA-256", new TextEncoder().encode(payload));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}
function frameFailure(f, allowed, policy, nowMs) {
  if (!f.unitId?.trim() || !f.missionId?.trim()) return "missing_identity";
  if (!SHA256_RX.test(f.sha256Hex ?? "")) return "invalid_sha256";
  if (!allowed.has(f.modality)) return "unsupported_modality";
  if (!Number.isFinite(f.depthMm) || f.depthMm < 0) return "invalid_depth";
  if (!Number.isInteger(f.sequence) || f.sequence < 0) return "invalid_sequence";
  if (!Number.isFinite(f.timestampMs) || f.timestampMs < 0 || nowMs - f.timestampMs > policy.maxLatencyMs || f.timestampMs > nowMs) return "latency_budget_exceeded";
  if (!Number.isInteger(f.payloadBytes) || f.payloadBytes <= 0 || f.payloadBytes > policy.maxFrameBytes) return "payload_size_exceeded";
  return null;
}
async function ingestMissionPayloadBatch(frames, policy, options = {}) {
  const t0 = performance.now();
  const allowed = validatePolicy2(policy);
  if (!Array.isArray(frames)) throw new MissionPipelineError("frames must be an array of MissionFrame objects");
  if (frames.length > policy.maxBufferFrames) {
    throw new MissionBackpressureError(`Buffered frame count ${frames.length} exceeds maxBufferFrames=${policy.maxBufferFrames}`);
  }
  const nowMs = options.nowMs ?? Date.now();
  if (!Number.isFinite(nowMs) || nowMs < 0) throw new MissionPipelineError("nowMs must be >= 0");
  const seenDedup = /* @__PURE__ */ new Set();
  const accepted = [];
  const rejected = [];
  const counts = { sonar: 0, optical: 0, acoustic_pos: 0, nav_log: 0 };
  let duplicatesDropped = 0;
  for (let i = 0; i < frames.length; i++) {
    const f = frames[i];
    if (!f || typeof f !== "object" || Array.isArray(f) || typeof f.frameId !== "string" || !f.frameId.trim()) {
      rejected.push({ frameId: `idx_${i}`, reason: "malformed_frame", modality: "unknown", timestampMs: 0 });
      continue;
    }
    const errReason = frameFailure(f, allowed, policy, nowMs);
    if (errReason) {
      rejected.push({ frameId: f.frameId, reason: errReason, modality: String(f.modality ?? "unknown"), timestampMs: Number.isFinite(f.timestampMs) ? f.timestampMs : 0 });
      continue;
    }
    const key = `${f.missionId}|${f.unitId}|${f.modality}|${f.sequence}`;
    if (seenDedup.has(key)) {
      duplicatesDropped++;
      rejected.push({ frameId: f.frameId, reason: "duplicate_sensor_frame", modality: f.modality, timestampMs: f.timestampMs });
      continue;
    }
    seenDedup.add(key);
    accepted.push(f);
    counts[f.modality]++;
  }
  const buckets = /* @__PURE__ */ new Map();
  for (const f of accepted) {
    const k = `${f.missionId}|${f.unitId}|${f.sequence}`;
    buckets.set(k, [...buckets.get(k) ?? [], f]);
  }
  const aligned = [];
  const groups = [];
  for (const b of buckets.values()) {
    const skewMs = Math.max(...b.map((x) => x.timestampMs)) - Math.min(...b.map((x) => x.timestampMs));
    if (skewMs > policy.maxDriftMs) {
      for (const f of b) {
        counts[f.modality]--;
        rejected.push({ frameId: f.frameId, reason: "inter_sensor_drift_exceeded", modality: f.modality, timestampMs: f.timestampMs });
      }
      continue;
    }
    aligned.push(...b);
    groups.push({ missionId: b[0].missionId, unitId: b[0].unitId, sequence: b[0].sequence, skewMs, modalities: b.map((x) => x.modality).sort(), frameIds: b.map((x) => x.frameId).sort() });
  }
  const syncDigest = await sha256Hex(JSON.stringify(aligned.map((f) => `${f.missionId}:${f.unitId}:${f.modality}:${f.sequence}:${f.sha256Hex.toLowerCase()}`).sort()));
  if (options.syncSink && aligned.length > 0) {
    try {
      await options.syncSink(aligned);
    } catch (err) {
      throw new MissionSinkError(`Mission payload sink failed: ${stripSecrets(err instanceof Error ? err.message : String(err))}`, syncDigest);
    }
  }
  return { framesIn: frames.length, framesAccepted: aligned.length, framesQuarantined: rejected.length, duplicatesDropped, alignedGroups: groups.length, conservationOk: frames.length === aligned.length + rejected.length, elapsedMs: Number((performance.now() - t0).toFixed(3)), syncDigest, acceptedByModality: counts, groups, rejected };
}
async function evaluateMissionPipelineBenchmark(frameCount = 1e3) {
  const hash = "b".repeat(64);
  const modalities = ["sonar", "optical", "acoustic_pos", "nav_log"];
  const policy = { maxDriftMs: 250, maxLatencyMs: 5e3, maxBufferFrames: 1200, maxFrameBytes: 65536 };
  const batch = Array.from({ length: frameCount }, (_, i) => ({
    frameId: `f-${i}`,
    unitId: "auv-01",
    missionId: "msn-bench",
    modality: modalities[i % 4],
    timestampMs: 5e5 + Math.floor(i / 4) % 50,
    sequence: Math.floor(i / 4),
    depthMm: 12e3 + i % 500,
    payloadBytes: 4096,
    sha256Hex: hash
  }));
  const latencies = [];
  let last;
  for (let r = 0; r < 25; r++) {
    const t0 = performance.now();
    last = await ingestMissionPayloadBatch(batch, policy, { nowMs: 501e3 });
    latencies.push(performance.now() - t0);
  }
  const sorted = [...latencies].sort((a, b) => a - b);
  const faultChecks = [
    async () => {
      try {
        await ingestMissionPayloadBatch(null, policy);
        return false;
      } catch {
        return true;
      }
    },
    async () => {
      try {
        await ingestMissionPayloadBatch([], { ...policy, maxBufferFrames: 0 });
        return false;
      } catch {
        return true;
      }
    },
    async () => {
      try {
        await ingestMissionPayloadBatch(batch.slice(0, 2), { ...policy, maxBufferFrames: 1 }, { nowMs: 501e3 });
        return false;
      } catch {
        return true;
      }
    },
    async () => (await ingestMissionPayloadBatch([null], policy, { nowMs: 501e3 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], sha256Hex: "bad" }], policy, { nowMs: 501e3 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], modality: "x" }], policy, { nowMs: 501e3 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], depthMm: -1 }], policy, { nowMs: 501e3 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], timestampMs: 495999 }], policy, { nowMs: 501e3 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], payloadBytes: 65537 }], policy, { nowMs: 501e3 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([batch[0], { ...batch[0], frameId: "dup" }], policy, { nowMs: 501e3 })).duplicatesDropped === 1,
    async () => (await ingestMissionPayloadBatch([batch[0], { ...batch[1], sequence: 0, timestampMs: batch[0].timestampMs + 300 }], policy, { nowMs: 501e3 })).framesQuarantined === 2,
    async () => {
      try {
        await ingestMissionPayloadBatch([batch[0]], policy, { nowMs: 501e3, syncSink: () => {
          throw new Error("timeout");
        } });
        return false;
      } catch {
        return true;
      }
    }
  ];
  let guardedFaultsCaught = 0;
  for (const run of faultChecks) if (await run()) guardedFaultsCaught++;
  return {
    framesIn: last.framesIn,
    conservationOk: last.conservationOk,
    p95Ms: Number((sorted[Math.max(0, Math.ceil(sorted.length * 0.95) - 1)] ?? 0).toFixed(3)),
    baselineFaultsCaught: 0,
    guardedFaultsCaught,
    faultCasesTotal: faultChecks.length
  };
}

// src/frontend-arch-gate.ts
var FrontendArchGateError = class extends Error {
  stage;
  constructor(stage, message) {
    super(message);
    this.name = "FrontendArchGateError";
    this.stage = stage;
  }
};
function validatePolicy3(policy) {
  if (!policy || !Array.isArray(policy.layerOrder) || policy.layerOrder.length === 0) {
    throw new FrontendArchGateError("invalid_policy", "layerOrder must be a non-empty array.");
  }
  const maxFrame = policy.maxFrameBudgetMs ?? 16;
  const maxAny = policy.maxAnyCount ?? 0;
  const maxA11y = policy.maxA11yViolations ?? 0;
  const minRatio = policy.minUnitTestRatio ?? 0;
  if (!Number.isFinite(maxFrame) || maxFrame <= 0) {
    throw new FrontendArchGateError("invalid_policy", "maxFrameBudgetMs must be > 0.");
  }
  if (!Number.isFinite(maxAny) || maxAny < 0 || !Number.isFinite(maxA11y) || maxA11y < 0 || !Number.isFinite(minRatio) || minRatio < 0 || minRatio > 1) {
    throw new FrontendArchGateError("invalid_policy", "Invalid policy threshold.");
  }
  const ranks = /* @__PURE__ */ new Map();
  policy.layerOrder.forEach((layer, idx) => {
    if (typeof layer !== "string" || !layer.trim()) throw new FrontendArchGateError("invalid_policy", "Empty layer name.");
    ranks.set(layer, idx);
  });
  return ranks;
}
function validateSnapshot(snap, ranks) {
  if (!snap || typeof snap !== "object" || Array.isArray(snap) || !Array.isArray(snap.modules) || snap.modules.length === 0) {
    throw new FrontendArchGateError("invalid_input", "Snapshot must be an object with non-empty modules.");
  }
  if (!Number.isFinite(snap.maxObservedFrameMs) || snap.maxObservedFrameMs < 0 || !Number.isFinite(snap.e2eTestCount) || snap.e2eTestCount < 0 || !Number.isFinite(snap.a11yViolations) || snap.a11yViolations < 0) {
    throw new FrontendArchGateError("invalid_input", "Snapshot numeric metrics must be finite and >= 0.");
  }
  const byPath = /* @__PURE__ */ new Map();
  for (const mod of snap.modules) {
    if (!mod || typeof mod.path !== "string" || !mod.path.trim() || !Array.isArray(mod.imports) || !Number.isFinite(mod.anyCount) || mod.anyCount < 0) {
      throw new FrontendArchGateError("invalid_input", "Malformed module entry.");
    }
    if (byPath.has(mod.path)) throw new FrontendArchGateError("invalid_input", `Duplicate module path "${mod.path}".`);
    if (!ranks.has(mod.layer)) throw new FrontendArchGateError("invalid_input", `Unknown layer "${mod.layer}".`);
    byPath.set(mod.path, mod);
  }
  return byPath;
}
function findCycleNodes(byPath) {
  const color = /* @__PURE__ */ new Map();
  const cyclic = /* @__PURE__ */ new Set();
  const stack = [];
  const dfs = (node) => {
    color.set(node, 1);
    stack.push(node);
    for (const dep of byPath.get(node)?.imports ?? []) {
      if (!byPath.has(dep)) continue;
      const st = color.get(dep) ?? 0;
      if (st === 1) stack.slice(stack.indexOf(dep)).forEach((p) => cyclic.add(p));
      else if (st === 0) dfs(dep);
    }
    stack.pop();
    color.set(node, 2);
  };
  for (const p of [...byPath.keys()].sort()) if ((color.get(p) ?? 0) === 0) dfs(p);
  return cyclic;
}
function auditFrontendArchitecture(snapshot, policy) {
  const ranks = validatePolicy3(policy);
  const byPath = validateSnapshot(snapshot, ranks);
  const violations = [];
  const bad = /* @__PURE__ */ new Set();
  const maxFrame = policy.maxFrameBudgetMs ?? 16;
  if ((policy.requireStrictTs ?? true) && !snapshot.strictTs) violations.push({ code: "STRICT_TS_DISABLED", target: "tsconfig", message: "Strict mode disabled." });
  if ((policy.requireCiPipeline ?? true) && !snapshot.ciConfigured) violations.push({ code: "CI_NOT_CONFIGURED", target: "ci", message: "CI not configured." });
  if ((policy.requireE2eTests ?? true) && snapshot.e2eTestCount < 1) violations.push({ code: "E2E_TESTS_MISSING", target: "e2e", message: "Missing E2E tests." });
  if (snapshot.maxObservedFrameMs > maxFrame + 1e-12) violations.push({ code: "FRAME_BUDGET_EXCEEDED", target: "render", message: `${snapshot.maxObservedFrameMs} ms > ${maxFrame} ms.` });
  if (snapshot.a11yViolations > (policy.maxA11yViolations ?? 0)) violations.push({ code: "A11Y_VIOLATIONS", target: "a11y", message: `${snapshot.a11yViolations} a11y violations.` });
  let tested = 0;
  for (const mod of [...byPath.values()].sort((a, b) => a.path.localeCompare(b.path))) {
    if (mod.hasUnitTest) tested += 1;
    if (mod.anyCount > (policy.maxAnyCount ?? 0)) {
      violations.push({ code: "ANY_COUNT_EXCEEDED", target: mod.path, message: `${mod.anyCount} 'any' usages.` });
      bad.add(mod.path);
    }
    const srcRank = ranks.get(mod.layer);
    for (const dep of [...mod.imports].sort()) {
      const target = byPath.get(dep);
      if (!target) {
        violations.push({ code: "UNRESOLVED_IMPORT", target: `${mod.path}->${dep}`, message: `Missing "${dep}".` });
        bad.add(mod.path);
      } else if (ranks.get(target.layer) > srcRank) {
        violations.push({ code: "LAYER_BOUNDARY_VIOLATION", target: `${mod.path}->${dep}`, message: `"${mod.layer}" -> "${target.layer}".` });
        bad.add(mod.path);
      }
    }
  }
  for (const p of [...findCycleNodes(byPath)].sort()) {
    violations.push({ code: "CIRCULAR_DEPENDENCY", target: p, message: `Cycle at "${p}".` });
    bad.add(p);
  }
  const unitTestRatio = Number((tested / byPath.size).toFixed(4));
  if (unitTestRatio < (policy.minUnitTestRatio ?? 0)) {
    violations.push({ code: "UNIT_TEST_RATIO_LOW", target: "tests", message: `Ratio ${unitTestRatio} below ${policy.minUnitTestRatio ?? 0}.` });
  }
  const cleanModules = byPath.size - bad.size;
  return { passed: violations.length === 0, modulesChecked: byPath.size, cleanModules, violatingModules: bad.size, conservationOk: byPath.size === cleanModules + bad.size, unitTestRatio, violations };
}
async function auditFrontendFromLoader(loader, policy) {
  let snapshot;
  try {
    snapshot = await loader();
  } catch (err) {
    throw new FrontendArchGateError("load_failed", `Failed to load snapshot: ${err instanceof Error ? err.message : String(err)}`);
  }
  return auditFrontendArchitecture(snapshot, policy);
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  ControlledReleaseError,
  DEFAULT_RUBRIC,
  EvalComparatorError,
  FrontendArchGateError,
  MissionBackpressureError,
  MissionPipelineError,
  MissionSinkError,
  MlopsRegistryError,
  ModelLineageRegistry,
  ZeroQ,
  auditDeploymentBundle,
  auditFrontendArchitecture,
  auditFrontendFromLoader,
  compactMedallionBatch,
  compareAiArchitectures,
  evaluateMissionPipelineBenchmark,
  evaluateModelSuite,
  ingestMissionPayloadBatch,
  processMedallionStream,
  repairEnvelope,
  runComparatorEvalSuite,
  verifyControlledRelease,
  verifyEnvelope
});
