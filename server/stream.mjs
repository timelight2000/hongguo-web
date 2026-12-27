import { pipeline } from "node:stream/promises";
import { fail } from "./errors.mjs";
import { probeMp4Head } from "./mp4.mjs";
import { withTimeout } from "./util.mjs";
import { createLogThrottle } from "./log-throttle.mjs";

const CHUNK = 1024 * 1024;
// 同一集同一档位的取址去重计数（只统计，供 /api/metrics 观察效果）。
const DEDUPE = { lookups: 0, shared: 0 };
// 允许的清晰度参数：auto=最高可用档，compat=官网 360P 明文兜底，其余按档位名精确匹配。
// 导出给 http/transcode 复用：转码路径（?tc=1）也必须走同一份白名单，
// 否则它成了绕过档位校验的后门（review S2）。
export const QUALITIES = new Set(["auto", "1080p", "720p", "540p", "480p", "360p", "compat"]);

// 解析 Range 头；非法或不满足返回 null（调用方回 416）。
export function byteRange(value, total) {
  if (!value) return [0, total - 1];
  const m = /^bytes=(\d*)-(\d*)$/.exec(value);
  if (!m || (!m[1] && !m[2])) return null;
  const start = m[1] ? Number(m[1]) : Math.max(0, total - Number(m[2]));
  const end = m[1] ? (m[2] ? Math.min(Number(m[2]), total - 1) : total - 1) : total - 1;
  return Number.isSafeInteger(start) && Number.isSafeInteger(end) && start >= 0 && start <= end && start < total
    ? [start, end]
    : null;
}

// 内置红果分集流：服务端分块解密后按 Range 吐出，浏览器只连本站。
export function createStreamHandler({ provider, limit = 6, cache = null, log = console.log, lightMax = 0 } = {}) {
  let active = 0;
  // 轻量请求（1 字节探测、256KB 预取预热这类总长 ≤1MB 的短 Range）不占播放槽：
  // 它们至多读一个 1MB chunk 就结束，不该和真实播放抢同一份 6 槽——尤其是探测
  // 不该排在「播放占满」的排队窗口后面，被等 10s 误判成服务器繁忙（此前 1 字节
  // 探测走完整 GET 路径，和播放流同槽排队）。独立小上限防探测风暴，满了直接
  // 503（轻量请求不排队）。
  const LIGHT_RANGE_MAX = 1024 * 1024;
  const envLight = Number(process.env.HONGGUO_LIGHT_MAX);
  const LIGHT_MAX = lightMax > 0 ? lightMax : (Number.isFinite(envLight) && envLight >= 1 ? Math.floor(envLight) : 16);
  let lightActive = 0;
  function lightRangeBytes(rangeHeader) {
    const m = /^bytes=(\d+)-(\d+)$/.exec(String(rangeHeader || ""));
    if (!m) return 0;
    const start = Number(m[1]);
    const end = Number(m[2]);
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start) return 0;
    return end - start + 1;
  }
  // 并发打满时不秒回 503：旧连接的 30-120s drain 宽限尾巴会短暂占满槽位，
  // 此刻「等一下就有」——排队等槽位（等待期只挂 socket、不占 CPU），等不到再 503。
  // 等待上限略低于前端 15s 硬看门狗，保证客户端先拿到明确 503 而不是自己超时。
  const SLOT_WAIT_MS = 10000;
  const WAITERS_MAX = 4;
  const waiters = [];
  function busyError() {
    return fail("BUSY", "同时播放数已达上限（" + limit + "），请稍后重试");
  }
  function acquireSlot(req) {
    if (active < limit) {
      active += 1;
      return Promise.resolve();
    }
    if (waiters.length >= WAITERS_MAX) return Promise.reject(busyError());
    return new Promise((resolve, reject) => {
      const entry = { resolve, reject, timer: null };
      const remove = () => {
        const at = waiters.indexOf(entry);
        if (at !== -1) waiters.splice(at, 1);
      };
      entry.timer = setTimeout(() => {
        remove();
        reject(busyError());
      }, SLOT_WAIT_MS);
      if (entry.timer.unref) entry.timer.unref();
      waiters.push(entry);
      // 排队期间客户端放弃（探测超时/用户离开）：让出队列位置，不白占。
      if (req && typeof req.on === "function") {
        req.on("close", () => {
          remove();
          if (entry.timer) clearTimeout(entry.timer);
          reject(busyError());
        });
      }
    });
  }
  function releaseSlot() {
    active -= 1;
    // 槽位让给队首：active-- 后立刻 active++ 净零，队列持续推进，少制造 503。
    const next = waiters.shift();
    if (next) {
      if (next.timer) clearTimeout(next.timer);
      active += 1;
      next.resolve();
    }
  }
  // 首块结构异常通常是整批节点/签名一起失效，按 epId 节流后每个剧集每 30s 只留一行。
  const warnLog = createLogThrottle({ intervalMs: 30000, logger: (line) => log(line) });
  // 取址结果（含首块解密所需的 key/prepared）按 epId+档位复用：一集被多人同时点开时，
  // 只有第一个请求去打上游取址，其余共享同一个 Promise / 同一条上游流，不再各自触发一次风控。
  // 解析成功后短时间内（RECENT_TTL_MS）也继续复用：播放器预取/重连/拖动会多次请求同一集，
  // 缓存尚未落盘时这里能省掉重复取址，避免偶发上游超时/限流把同一集连续打成 503。
  // 每次 chunk 成功会续期，正在播放的集不会被中途淘汰。
  const RECENT_TTL_MS = 10 * 60 * 1000;
  const RECENT_MAX = 32;
  const inflight = new Map();
  const recent = new Map();

  function recentKey(epId, wanted) {
    return epId + "|" + wanted;
  }
  function forgetRecent(key) {
    recent.delete(key);
  }
  function forgetEpisode(epId) {
    const prefix = epId + "|";
    for (const key of Array.from(recent.keys())) {
      if (key.startsWith(prefix)) recent.delete(key);
    }
  }
  function recentStream(epId, wanted) {
    const key = recentKey(epId, wanted);
    const hit = recent.get(key);
    if (!hit) return null;
    if (Date.now() - hit.at >= RECENT_TTL_MS) {
      recent.delete(key);
      return null;
    }
    // 触碰 LRU：活跃条目留在队尾。
    recent.delete(key);
    recent.set(key, hit);
    return hit.stream;
  }
  function rememberStream(key, stream) {
    if (!stream || typeof stream.chunk !== "function") return stream;
    const chunk = stream.chunk.bind(stream);
    let tracked = null;
    const touch = () => {
      const hit = recent.get(key);
      if (!hit || hit.stream !== tracked) return;
      hit.at = Date.now();
      recent.delete(key);
      recent.set(key, hit);
    };
    // chunk 失败（CDN 地址过期/上游断连）时忘掉这份解析结果，下一次请求重新取址。
    tracked = {
      ...stream,
      chunk: async (start, end) => {
        try {
          const data = await chunk(start, end);
          touch();
          return data;
        } catch (error) {
          const hit = recent.get(key);
          if (hit && hit.stream === tracked) recent.delete(key);
          throw error;
        }
      },
    };
    recent.delete(key);
    recent.set(key, { stream: tracked, at: Date.now() });
    while (recent.size > RECENT_MAX) {
      recent.delete(recent.keys().next().value);
    }
    return tracked;
  }

  function streamFor(epId, wanted, fresh) {
    const key = recentKey(epId, wanted);
    if (fresh) forgetRecent(key);
    else {
      const cached = recentStream(epId, wanted);
      if (cached) return Promise.resolve(cached);
    }
    const flightKey = key + (fresh ? "|fresh" : "");
    const running = inflight.get(flightKey);
    if (running) {
      DEDUPE.shared += 1;
      return running;
    }
    DEDUPE.lookups += 1;
    const task = withTimeout(
      provider.stream(epId, fresh ? { quality: wanted, fresh: true } : { quality: wanted }),
      30000,
      "视频流初始化超时"
    ).then((stream) => rememberStream(key, stream)).finally(() => {
      if (inflight.get(flightKey) === task) inflight.delete(flightKey);
    });
    inflight.set(flightKey, task);
    return task;
  }

  // 取流 + 解析 Range + 读首块。fresh=true 时绕过 provider 的取址缓存（换节点用）。
  async function resolveOnce(epId, wanted, rangeHeader, fresh) {
    const stream = await streamFor(epId, wanted, fresh);
    const range = byteRange(rangeHeader, stream.total);
    if (!range) return { stream, range: null, first: null };
    const [start, end] = range;
    const first = await withTimeout(
      stream.chunk(start, Math.min(start + CHUNK - 1, end)),
      20000,
      "视频分块读取超时"
    );
    return { stream, range, first };
  }

  // 明确指定档位时先查该档编码：H.266/VVC 任何浏览器都解不了，直接 415 比给一段黑屏流更诚实。
  // 只查缓存过的档位信息，查不到就放行（不为了拒绝一个请求去打上游）。
  async function codecOfTier(epId, key) {
    if (typeof provider.quality !== "function") return "";
    try {
      const info = await provider.quality(epId);
      const tier = ((info && info.tiers) || []).find((item) => item.key === key);
      return tier ? String(tier.codec || "") : "";
    } catch {
      return "";
    }
  }

  const serveStream = async function (req, res, epId, quality, allowVvc = false) {
    const wanted = String(quality || "auto").toLowerCase();
    if (!QUALITIES.has(wanted)) throw fail("BAD_INPUT", "清晰度参数无效");
    if (!["GET", "HEAD"].includes(req.method)) throw fail("BAD_METHOD", "只支持 GET / HEAD");
    if (!/^(?:[1-9]\d{0,29}|v1_[A-Za-z0-9_-]{20,40})$/.test(epId)) throw fail("BAD_INPUT", "剧集 id 无效");

    // HEAD 只回元数据：不去解析播放地址（要打上游取址接口）、不占用播放槽位。
    // 旧实现 HEAD 也会跑一遍 provider.stream，等于探活就触发一次上游风控。
    if (req.method === "HEAD") {
      res.writeHead(200, {
        "content-type": "video/mp4",
        "accept-ranges": "bytes",
        "cache-control": "no-store",
      });
      return res.end();
    }
    // 并发打满：排队等槽位（旧连接宽限尾巴很快会释放），等不到/队列满才 503（带 Retry-After）。
    // 轻量短 Range 走独立计数（见 LIGHT_MAX），不占播放槽、不排队。
    const isLight = (() => {
      const size = lightRangeBytes(req.headers.range);
      return size > 0 && size <= LIGHT_RANGE_MAX;
    })();
    let light = false;
    if (isLight) {
      if (lightActive >= LIGHT_MAX) throw fail("BUSY", "同时请求数已达上限，请稍后重试");
      lightActive += 1;
      light = true;
    } else {
      await acquireSlot(req);
    }
    try {
      // 排队期间客户端已经断开：直接释放槽位，不再打上游取址。
      if (req.destroyed || res.destroyed) return;
      // 解密缓存命中：文件已经是完整 MP4，直接按 Range 从磁盘吐，不再逐块解密/打上游。
      // 放在 VVC 编码校验之前：缓存来自起播时校验过的可播流，命中时不必再向上游查档位编码，
      // 上游限流/超时期间同集重连也能毫秒级从本地恢复。
      if (cache) {
        let cached = await cache.open(epId, wanted).catch(() => null);
        // 预热可能由显式档位写入 VVC 缓存实体；命中缓存也不能绕过 VVC 拦截。
        // 显式档位 → 415；auto/compat → 视为缓存未命中、落到实时取流（服务端选档不会挑
        // VVC），避免浏览器拿到解不了的 VVC 流（v0.19.9 线上案例：预热 720p 落盘 VVC，
        // q=auto 直接命中它，连播降级 360P 并多等 8s）。
        if (cached && !allowVvc && String(cached.codec || "").toLowerCase() === "vvc") {
          if (wanted === "auto" || wanted === "compat") cached = null;
          else throw fail(
            "CODEC_UNSUPPORTED",
            "该清晰度是 H.266/VVC 编码，浏览器无法解码；需要直取请加 vvc=1"
          );
        }
        if (cached && cached.total > 0) {
          const range = byteRange(req.headers.range, cached.total);
          if (!range) {
            res.writeHead(416, { "content-range": "bytes */" + cached.total });
            return res.end();
          }
          const [start, end] = range;
          const headers = {
            "content-type": "video/mp4",
            "accept-ranges": "bytes",
            "content-length": end - start + 1,
            "cache-control": "no-store",
            "x-stream-quality": String(cached.quality || wanted),
            "x-stream-codec": String(cached.codec || ""),
            "x-episode-cache": "hit",
          };
          if (req.headers.range) headers["content-range"] = "bytes " + start + "-" + end + "/" + cached.total;
          res.writeHead(req.headers.range ? 206 : 200, headers);
          try {
            await pipeline(cached.createReadStream(start, end), res);
          } catch {
            if (!res.destroyed) res.destroy();
          }
          return;
        }
      }

      // auto/compat 由服务端选档，不会挑 VVC；显式点档位时才需要这层拦截。
      if (!allowVvc && wanted !== "auto" && wanted !== "compat") {
        const codec = await codecOfTier(epId, wanted);
        if (codec === "vvc") {
          throw fail(
            "CODEC_UNSUPPORTED",
            "该清晰度是 H.266/VVC 编码，浏览器无法解码；需要直取请加 vvc=1"
          );
        }
      }

      let attempt = await resolveOnce(epId, wanted, req.headers.range, false);
      if (!attempt.range) {
        res.writeHead(416, { "content-range": "bytes */" + attempt.stream.total });
        return res.end();
      }

      // 首块结构校验：只在从头取时做（Range 落在文件中间时首块本来就不是盒子头）。
      // 不合法说明取到的节点/模型已失效，清缓存重取一次，仍不对才报错。
      let headRetried = false;
      if (attempt.range[0] === 0 && attempt.first && attempt.first.length >= 8) {
        const probe = probeMp4Head(attempt.first);
        if (!probe.ok) {
          warnLog("stream_head_invalid|" + epId + "|" + wanted, {
            event: "stream_head_invalid",
            epId,
            quality: wanted,
            box: probe.box,
            size: probe.size,
            bytes: probe.bytes,
            reason: probe.reason,
          });
          headRetried = true;
          if (typeof provider.invalidate === "function") provider.invalidate(epId);
          forgetEpisode(epId);
          attempt = await resolveOnce(epId, wanted, req.headers.range, true);
          if (!attempt.range) {
            res.writeHead(416, { "content-range": "bytes */" + attempt.stream.total });
            return res.end();
          }
          const again = attempt.first && attempt.first.length >= 8 ? probeMp4Head(attempt.first) : { ok: true };
          if (!again.ok) {
            throw fail(
              "UPSTREAM_EMPTY",
              "红果播放源返回异常数据（首块不是 MP4），已重新取址一次仍失败，请稍后重试或切换数据源"
            );
          }
        }
      }

      const { stream, range, first } = attempt;
      const [start, end] = range;
      const headers = {
        "content-type": "video/mp4",
        "accept-ranges": "bytes",
        "content-length": end - start + 1,
        "cache-control": "no-store",
        // 实际选中的档位与编码：前端/测试可据此判断是否发生了降级（如 1080p → 360P）。
        "x-stream-quality": String(stream.quality || wanted),
        "x-stream-codec": String(stream.codec || ""),
      };
      if (headRetried) headers["x-stream-head-retry"] = "1";
      if (req.headers.range) headers["content-range"] = "bytes " + start + "-" + end + "/" + stream.total;

      // 首块已经取到并校验过，这里才写头：解密失败时还能回错误码，而不是发出半截响应
      res.writeHead(req.headers.range ? 206 : 200, headers);

      // drain 宽限要区分两种「不读」：
      // ① 真播放器——本地缓冲填满（浏览器/MediaPlayer 预缓冲）后会长时间停读，期间 write 一直
      //    返回 false 且 drain 不触发；掐断它=客户端缓冲耗尽后卡死（2.1.25 线上反馈的「播放中
      //    停止且无法继续」的服务端诱因之一）。对消费过数据的客户端放宽到 120s。
      // ② 只连不读的死连接（攻击/挂起客户端）——从未消费过数据，维持 30s 掐断以释放并发槽位（review S8）。
      let sentBytes = 0;
      let everDrained = false;
      const t0 = Date.now();
      for (let offset = start; offset <= end && !res.destroyed; offset += CHUNK) {
        const chunk = offset === start
          ? first
          : await withTimeout(stream.chunk(offset, Math.min(offset + CHUNK - 1, end)), 20000, "视频分块读取超时");
        if (res.destroyed) break;
        sentBytes += chunk.length;
        if (!res.write(chunk)) {
          const drained = await new Promise((resolve) => {
            let timer = null;
            const finish = (ok) => {
              if (timer) clearTimeout(timer);
              res.off("drain", onDrain);
              res.off("close", onClose);
              resolve(ok);
            };
            const onDrain = () => { everDrained = true; finish(true); };
            const onClose = () => finish(false);
            timer = setTimeout(() => {
              console.log(JSON.stringify({ event: "stream_drain_killed", epId, quality: wanted, bytes: sentBytes, ms: Date.now() - t0 }));
              finish(false);
              res.destroy();
            }, everDrained ? 120000 : 30000);
            if (timer.unref) timer.unref();
            res.once("drain", onDrain);
            res.once("close", onClose);
          });
          if (!drained) break;
        }
      }
      res.end();
    } finally {
      if (light) lightActive -= 1;
      else releaseSlot();
    }
  };

  // 供 /api/metrics 观察去重效果：shared 越多说明并发同集请求被合并得越多。
  serveStream.dedupe = () => ({ ...DEDUPE });
  // 活跃内置流数量：OTA 安全闸门据此判断能否自动重启（不暴露给前端）。
  serveStream.active = () => active;
  // 轻量在途数（探测/预取预热）：与播放槽分开计数，供 /api/metrics 观察。
  serveStream.light = () => lightActive;
  return serveStream;
}
