//! Magpie 桥：把本机叠号里用户勾选加入的 Muse 账号做成号池，
//! 以 OpenAI 视频接口（/v1/videos）暴露给 magpie 插件。
//!
//! 安全边界：只绑 127.0.0.1；除 GET /magpie/health 外全部 Bearer token
//! 常量时间比较；health 只回 alias/分组名/额度百分比，不回 cookie、邮箱、
//! uuid。不做账号注册、不导出 cookie、不对外提供服务。

use crate::browser_bridge::{constant_time_eq, generate_bridge_token};
use crate::session_manager::{MagpiePoolAccount, MagpiePoolGroup, SessionManager};
use crate::storage::{
  default_magpie_bridge_port, now_ms, MagpieBridgeConfig, MagpieBridgeStatus,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tauri::AppHandle;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const TASK_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const MAX_RETRIES: usize = 2;
const QUOTA_COOLDOWN_MS: u64 = 6 * 60 * 60 * 1000;
const FAIL_COOLDOWN_MS: u64 = 5 * 60 * 1000;

#[derive(Debug, Clone)]
struct BridgeTask {
  id: String,
  status: String, // queued | running | completed | failed
  account_alias: Option<String>,
  account_uuid: Option<String>,
  prompt: String,
  seconds: Option<f64>,
  size: Option<String>,
  segment: Option<Value>,
  media_local_path: Option<String>,
  media_url: Option<String>,
  mime_type: Option<String>,
  text: Option<String>,
  error: Option<String>,
  created_at_ms: u64,
}

impl BridgeTask {
  fn to_json(&self, port: u16) -> Value {
    json!({
      "id": self.id,
      "object": "video",
      "status": self.status,
      "account_alias": self.account_alias,
      "prompt": self.prompt,
      "seconds": self.seconds,
      "size": self.size,
      "segment": self.segment,
      "url": if self.status == "completed" {
        Some(format!("http://127.0.0.1:{port}/v1/videos/{}/content", self.id))
      } else {
        None
      },
      "media_url": self.media_url,
      "text": self.text,
      "error": self.error,
      "created_at_ms": self.created_at_ms,
    })
  }
}

#[derive(Default)]
struct BridgeState {
  tasks: StdMutex<HashMap<String, BridgeTask>>,
  busy: StdMutex<HashSet<String>>,
  cooldown_until_ms: StdMutex<HashMap<String, u64>>,
  last_used_ms: StdMutex<HashMap<String, u64>>,
  /// idempotency-key -> task id，防插件超时重试重复提交同一段。
  idempotency: StdMutex<HashMap<String, String>>,
  /// 全局同时运行任务数（每账号并发1之外再加全局上限）。
  running: StdMutex<usize>,
}

impl BridgeState {
  fn queue_len(&self) -> usize {
    self
      .tasks
      .lock()
      .map(|t| {
        t.values()
          .filter(|task| task.status == "queued" || task.status == "running")
          .count()
      })
      .unwrap_or(0)
  }
}

pub struct MagpieBridgeRuntime {
  config: StdMutex<MagpieBridgeConfig>,
  running: AtomicBool,
  last_error: StdMutex<Option<String>>,
  server_stop: StdMutex<Option<oneshot::Sender<()>>>,
  server_handle: tokio::sync::Mutex<Option<tauri::async_runtime::JoinHandle<()>>>,
  lifecycle_lock: tokio::sync::Mutex<()>,
  state: Arc<BridgeState>,
  pool_count: Arc<AtomicUsize>,
}

impl MagpieBridgeRuntime {
  pub fn new(mut initial_cfg: MagpieBridgeConfig) -> Arc<Self> {
    if initial_cfg.port < 1024 {
      initial_cfg.port = default_magpie_bridge_port();
    }
    if initial_cfg.token.trim().is_empty() {
      initial_cfg.token = generate_bridge_token();
    }
    Arc::new(Self {
      config: StdMutex::new(initial_cfg),
      running: AtomicBool::new(false),
      last_error: StdMutex::new(None),
      server_stop: StdMutex::new(None),
      server_handle: tokio::sync::Mutex::new(None),
      lifecycle_lock: tokio::sync::Mutex::new(()),
      state: Arc::new(BridgeState::default()),
      pool_count: Arc::new(AtomicUsize::new(0)),
    })
  }

  pub fn status(&self) -> MagpieBridgeStatus {
    let cfg = self.config.lock().map(|g| g.clone()).unwrap_or_default();
    let port = if cfg.port >= 1024 {
      cfg.port
    } else {
      default_magpie_bridge_port()
    };
    MagpieBridgeStatus {
      supported: true,
      enabled: cfg.enabled,
      running: self.running.load(Ordering::SeqCst),
      port,
      token: cfg.token.clone(),
      endpoint: format!("http://127.0.0.1:{port}/v1"),
      pool_accounts: self.pool_count.load(Ordering::SeqCst),
      bridge_version: env!("CARGO_PKG_VERSION").to_string(),
      app_version: env!("CARGO_PKG_VERSION").to_string(),
      last_error: self.last_error.lock().ok().and_then(|g| g.clone()),
    }
  }

  fn stop(&self) {
    if let Ok(mut guard) = self.server_stop.lock() {
      if let Some(tx) = guard.take() {
        let _ = tx.send(());
      }
    }
    self.running.store(false, Ordering::SeqCst);
  }

  pub async fn sync_with_config(
    self: &Arc<Self>,
    mgr: Arc<SessionManager>,
    app: AppHandle,
    mut next_cfg: MagpieBridgeConfig,
  ) {
    let _guard = self.lifecycle_lock.lock().await;
    self.stop();
    if let Some(prev) = self.server_handle.lock().await.take() {
      let _ = tokio::time::timeout(Duration::from_millis(600), prev).await;
    }
    if next_cfg.port < 1024 {
      next_cfg.port = default_magpie_bridge_port();
    }
    if next_cfg.token.trim().is_empty() {
      next_cfg.token = generate_bridge_token();
    }
    if let Ok(mut g) = self.config.lock() {
      *g = next_cfg.clone();
    }
    if let Ok(mut g) = self.last_error.lock() {
      *g = None;
    }
    let (accounts, _) = mgr.magpie_pool_snapshot().await;
    self.pool_count.store(accounts.len(), Ordering::SeqCst);
    // 零复制配对：开启写 magpie-bridge.json 供插件自动读，关闭删除。
    crate::session_manager::write_magpie_pairing(
      &mgr.magpie_app_data_dir().await, &next_cfg);
    if !next_cfg.enabled {
      return;
    }
    // 桥开启时给每个已加入账号补建 magpie-muse 旁聊。
    mgr.ensure_magpie_topics_for_pool(&app).await;

    let bind_addr = format!("127.0.0.1:{}", next_cfg.port);
    let listener = match TcpListener::bind(&bind_addr).await {
      Ok(l) => l,
      Err(err) => {
        if let Ok(mut g) = self.last_error.lock() {
          *g = Some(format!("绑定 Magpie 桥端口 {bind_addr} 失败: {err}"));
        }
        return;
      }
    };
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    if let Ok(mut guard) = self.server_stop.lock() {
      *guard = Some(stop_tx);
    }
    self.running.store(true, Ordering::SeqCst);
    let rt = Arc::clone(self);
    let expected_token = next_cfg.token.clone();
    let port = next_cfg.port;
    let handle = tauri::async_runtime::spawn(async move {
      loop {
        tokio::select! {
          _ = &mut stop_rx => break,
          accepted = listener.accept() => {
            match accepted {
              Ok((stream, _)) => {
                let ctx = ConnCtx {
                  mgr: Arc::clone(&mgr),
                  app: app.clone(),
                  state: Arc::clone(&rt.state),
                  pool_count: Arc::clone(&rt.pool_count),
                  token: expected_token.clone(),
                  port,
                };
                tauri::async_runtime::spawn(async move {
                  let _ = handle_connection(stream, ctx).await;
                });
              }
              Err(err) => {
                if let Ok(mut g) = rt.last_error.lock() {
                  *g = Some(format!("Magpie 桥接收连接失败: {err}"));
                }
                break;
              }
            }
          }
        }
      }
      rt.running.store(false, Ordering::SeqCst);
    });
    *self.server_handle.lock().await = Some(handle);
  }

}

#[derive(Clone)]
struct ConnCtx {
  mgr: Arc<SessionManager>,
  app: AppHandle,
  state: Arc<BridgeState>,
  pool_count: Arc<AtomicUsize>,
  token: String,
  port: u16,
}

// ---------- 纯逻辑（可测） ----------

/// 选号范围 = 已加入 ∩（所选账号 ∪ 所选分组展开）；pinned 单账号优先。
/// 选了不存在的账号/分组返回 Err 并报名字。
pub fn resolve_selection(
  accounts: &[MagpiePoolAccount],
  groups: &[MagpiePoolGroup],
  selected_accounts: &[String],
  selected_groups: &[String],
  pinned_account: Option<&str>,
) -> Result<Vec<String>, String> {
  let by_alias: HashMap<&str, &MagpiePoolAccount> =
    accounts.iter().map(|a| (a.alias.as_str(), a)).collect();
  let mut unknown: Vec<String> = Vec::new();
  let mut scope: Vec<String> = Vec::new();
  let mut push = |uuid: &str, scope: &mut Vec<String>| {
    if !scope.iter().any(|u| u == uuid) {
      scope.push(uuid.to_string());
    }
  };
  if let Some(pinned) = pinned_account.map(str::trim).filter(|s| !s.is_empty()) {
    // 单任务指定账号是真固定：范围只有它，不与所选账号/分组合并。
    return match by_alias.get(pinned) {
      Some(acc) => Ok(vec![acc.uuid.clone()]),
      None => Err(format!(
        "所选账号/分组不在 Magpie 号池中: {pinned}（请在叠号设置里勾选加入，或修正名称）"
      )),
    };
  }
  for name in selected_accounts {
    match by_alias.get(name.as_str()) {
      Some(acc) => push(&acc.uuid.clone(), &mut scope),
      None => unknown.push(name.clone()),
    }
  }
  for name in selected_groups {
    match groups.iter().find(|g| &g.name == name) {
      Some(group) => {
        for uuid in &group.member_uuids {
          push(uuid, &mut scope);
        }
      }
      None => unknown.push(format!("@{name}")),
    }
  }
  if !unknown.is_empty() {
    return Err(format!(
      "所选账号/分组不在 Magpie 号池中: {}（请在叠号设置里勾选加入，或修正名称）",
      unknown.join(", ")
    ));
  }
  if scope.is_empty() {
    scope = accounts.iter().map(|a| a.uuid.clone()).collect();
  }
  Ok(scope)
}

/// 在范围内挑一个空闲、未冷却、已登录的账号：quota_percent 低优先，
/// 其次最近最少用。busy/cooldown/last_used 以 uuid 为键。
pub fn pick_account<'a>(
  accounts: &'a [MagpiePoolAccount],
  scope: &[String],
  busy: &HashSet<String>,
  cooldown_until_ms: &HashMap<String, u64>,
  last_used_ms: &HashMap<String, u64>,
  now: u64,
) -> Option<&'a MagpiePoolAccount> {
  accounts
    .iter()
    .filter(|a| scope.iter().any(|u| u == &a.uuid))
    .filter(|a| a.ready)
    .filter(|a| !busy.contains(&a.uuid))
    .filter(|a| cooldown_until_ms.get(&a.uuid).copied().unwrap_or(0) <= now)
    .filter(|a| a.quota_percent.map(|q| q < 100).unwrap_or(true))
    .min_by_key(|a| {
      (
        a.quota_percent.unwrap_or(50),
        last_used_ms.get(&a.uuid).copied().unwrap_or(0),
      )
    })
}

pub fn is_quota_error(text: &str) -> bool {
  let lower = text.to_ascii_lowercase();
  [
    "额度", "上限", "用完", "耗尽", "quota", "limit reached", "rate limit",
    "too many requests", "429", "insufficient", "exceeded",
  ]
  .iter()
  .any(|needle| lower.contains(needle) || text.contains(needle))
}

pub fn health_payload(
  accounts: &[MagpiePoolAccount],
  groups: &[MagpiePoolGroup],
  busy: &HashSet<String>,
  queue: usize,
) -> Value {
  json!({
    "app": "diehao",
    "kind": "magpie-bridge",
    "apiVersion": 1,
    "bridgeVersion": env!("CARGO_PKG_VERSION"),
    "capabilities": {"assemble": true, "groups": true, "segments": true},
    "compat": {"apiVersion": 1, "pairingSchema": 1,
      "upgradeHint": "插件与桥任一更新都应兼容；若插件提示不兼容，请升级提示的那一端"},
    "version": env!("CARGO_PKG_VERSION"),
    "queue": queue,
    "accounts": accounts.iter().map(|a| json!({
      "alias": a.alias,
      "provider": "muse",
      "topic": "magpie-muse",
      "ready": a.ready,
      "busy": busy.contains(&a.uuid),
      "maxVideoSeconds": a.max_video_seconds,
      "quotaPercent": a.quota_percent,
    })).collect::<Vec<_>>(),
    "groups": groups.iter().map(|g| json!({
      "name": g.name,
      "members": g.member_aliases,
    })).collect::<Vec<_>>(),
  })
}

fn percent_decode(raw: &str) -> String {
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'%' && i + 2 < bytes.len() {
      if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
        if let Ok(v) = u8::from_str_radix(hex, 16) {
          out.push(v);
          i += 3;
          continue;
        }
      }
    }
    out.push(bytes[i]);
    i += 1;
  }
  String::from_utf8_lossy(&out).to_string()
}

fn parse_selection_header(headers: &HashMap<String, String>, name: &str) -> Vec<String> {
  headers
    .get(name)
    .map(|v| {
      v.split(',')
        .map(|s| percent_decode(s.trim()))
        .filter(|s| !s.is_empty())
        .collect()
    })
    .unwrap_or_default()
}

fn parse_selection_body(body: &Value, key: &str) -> Vec<String> {
  body
    .get(key)
    .and_then(|v| v.as_array())
    .map(|arr| {
      arr.iter()
        .filter_map(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
    })
    .unwrap_or_default()
}

fn task_message(task: &BridgeTask, input_reference: Option<&str>) -> String {
  let mut lines = vec![
    format!("[magpie 任务 {}]", task.id),
    format!("请生成一段视频：{}", task.prompt),
  ];
  let mut specs = Vec::new();
  if let Some(secs) = task.seconds {
    specs.push(format!("时长 {secs} 秒"));
  }
  if let Some(size) = &task.size {
    specs.push(format!("尺寸 {size}"));
  }
  if !specs.is_empty() {
    lines.push(specs.join("，"));
  }
  if let Some(seg) = &task.segment {
    let idx = seg.get("index").and_then(|v| v.as_u64()).unwrap_or(0);
    let total = seg.get("total").and_then(|v| v.as_u64()).unwrap_or(0);
    let start = seg.get("start").and_then(|v| v.as_f64()).unwrap_or(0.0);
    let end = seg.get("end").and_then(|v| v.as_f64()).unwrap_or(0.0);
    if total > 1 {
      lines.push(format!(
        "这是全片分段 {idx}/{total}（{start}-{end} 秒）。协调性要求：与全片其他分段保持同一角色外观、服装、场景风格、色调与叙事连续性；承接上一段结尾的动作与情绪，不要重复上一段内容；结尾留自然衔接点，不要提前收尾（最后一段则完整收束）。"
      ));
    }
  }
  if let Some(reference) = input_reference {
    if !reference.starts_with("data:") {
      lines.push(format!("参考图：{reference}"));
    }
  }
  lines.push("完成后请直接把视频发在这条对话里。".to_string());
  lines.join("\n")
}

// ---------- HTTP ----------

async fn write_response(
  stream: &mut TcpStream,
  status: &str,
  content_type: &str,
  body: &[u8],
) -> Result<(), String> {
  let header = format!(
    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  stream
    .write_all(header.as_bytes())
    .await
    .map_err(|e| e.to_string())?;
  stream.write_all(body).await.map_err(|e| e.to_string())?;
  stream.flush().await.map_err(|e| e.to_string())
}

async fn write_json(stream: &mut TcpStream, status: &str, payload: &Value) -> Result<(), String> {
  write_response(
    stream,
    status,
    "application/json; charset=utf-8",
    payload.to_string().as_bytes(),
  )
  .await
}

async fn read_http_request(
  stream: &mut TcpStream,
) -> Result<(String, HashMap<String, String>, Vec<u8>), String> {
  let mut buf = Vec::with_capacity(4096);
  let mut tmp = [0u8; 4096];
  let header_end = loop {
    if buf.len() > 262_144 {
      return Err("HTTP 请求头过大".to_string());
    }
    let n = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut tmp))
      .await
      .map_err(|_| "读取 HTTP 请求超时".to_string())?
      .map_err(|e| e.to_string())?;
    if n == 0 {
      return Err("连接已关闭".to_string());
    }
    buf.extend_from_slice(&tmp[..n]);
    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
      break pos;
    }
  };
  let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
  let mut lines = head.lines();
  let req_line = lines.next().unwrap_or("").to_string();
  let mut headers = HashMap::new();
  for line in lines {
    if let Some((k, v)) = line.split_once(':') {
      headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
    }
  }
  let max_body = 64 * 1024 * 1024;
  let mut body = buf[header_end + 4..].to_vec();
  if headers
    .get("transfer-encoding")
    .map(|v| v.to_ascii_lowercase().contains("chunked"))
    .unwrap_or(false)
  {
    // 简化 chunked 解码：读到连接关闭/超时后按块解析。
    loop {
      match tokio::time::timeout(Duration::from_millis(500), stream.read(&mut tmp)).await {
        Ok(Ok(0)) | Err(_) => break,
        Ok(Ok(n)) => {
          body.extend_from_slice(&tmp[..n]);
          if body.len() > max_body {
            return Err("请求体过大".to_string());
          }
        }
        Ok(Err(e)) => return Err(e.to_string()),
      }
    }
    let mut decoded = Vec::new();
    let mut pos = 0usize;
    while pos < body.len() {
      let Some(rel) = body[pos..].windows(2).position(|w| w == b"\r\n") else {
        break;
      };
      let size_line = String::from_utf8_lossy(&body[pos..pos + rel]).to_string();
      let chunk_len =
        usize::from_str_radix(size_line.split(';').next().unwrap_or("").trim(), 16)
          .unwrap_or(0);
      pos += rel + 2;
      if chunk_len == 0 {
        break;
      }
      let end = (pos + chunk_len).min(body.len());
      decoded.extend_from_slice(&body[pos..end]);
      pos = end + 2;
    }
    return Ok((req_line, headers, decoded));
  }
  let content_len: usize = headers
    .get("content-length")
    .and_then(|v| v.parse().ok())
    .unwrap_or(0);
  if content_len > max_body {
    return Err("请求体过大".to_string());
  }
  while body.len() < content_len {
    let n = tokio::time::timeout(Duration::from_secs(30), stream.read(&mut tmp))
      .await
      .map_err(|_| "读取 HTTP 请求体超时".to_string())?
      .map_err(|e| e.to_string())?;
    if n == 0 {
      break;
    }
    body.extend_from_slice(&tmp[..n]);
  }
  body.truncate(content_len);
  Ok((req_line, headers, body))
}

async fn handle_connection(mut stream: TcpStream, ctx: ConnCtx) -> Result<(), String> {
  let (req_line, headers, body) = read_http_request(&mut stream).await?;
  let mut parts = req_line.split_whitespace();
  let method = parts.next().unwrap_or("").to_string();
  let raw_path = parts.next().unwrap_or("/").to_string();
  let path = raw_path.split('?').next().unwrap_or("/").to_string();

  if method == "GET" && path == "/magpie/health" {
    let (accounts, groups) = ctx.mgr.magpie_pool_snapshot().await;
    ctx.pool_count.store(accounts.len(), Ordering::SeqCst);
    let busy = ctx.state.busy.lock().map(|g| g.clone()).unwrap_or_default();
    let payload = health_payload(&accounts, &groups, &busy, ctx.state.queue_len());
    return write_json(&mut stream, "200 OK", &payload).await;
  }

  let auth_header = headers.get("authorization").map(String::as_str).unwrap_or("");
  let presented = auth_header
    .strip_prefix("Bearer ")
    .or_else(|| auth_header.strip_prefix("bearer "))
    .map(str::trim)
    .unwrap_or("");
  if ctx.token.is_empty() || !constant_time_eq(presented, &ctx.token) {
    return write_json(
      &mut stream,
      "401 Unauthorized",
      &json!({ "error": { "message": "unauthorized" } }),
    )
    .await;
  }

  if method == "GET" && path == "/v1/models" {
    return write_json(
      &mut stream,
      "200 OK",
      &json!({ "object": "list", "data": [{ "id": "muse-video", "object": "model", "owned_by": "diehao-magpie-bridge" }] }),
    )
    .await;
  }

  if method == "POST" && (path == "/v1/videos" || path == "/v1/videos/generations") {
    return create_video(&mut stream, &ctx, &headers, &body).await;
  }
  if method == "POST" && path == "/v1/videos/assemble" {
    return assemble_videos(&mut stream, &ctx, &body).await;
  }
  if method == "GET" {
    if let Some(rest) = path.strip_prefix("/v1/videos/") {
      if let Some(id) = rest.strip_suffix("/content") {
        return video_content(&mut stream, &ctx, id).await;
      }
      if !rest.contains('/') {
        let task = ctx
          .state
          .tasks
          .lock()
          .ok()
          .and_then(|t| t.get(rest).cloned());
        return match task {
          Some(task) => write_json(&mut stream, "200 OK", &task.to_json(ctx.port)).await,
          None => {
            write_json(
              &mut stream,
              "404 Not Found",
              &json!({ "error": { "message": format!("任务 {rest} 不存在") } }),
            )
            .await
          }
        };
      }
    }
  }

  write_json(
    &mut stream,
    "404 Not Found",
    &json!({ "error": { "message": format!("Magpie 桥没有 {method} {path}") } }),
  )
  .await
}

async fn create_video(
  stream: &mut TcpStream,
  ctx: &ConnCtx,
  headers: &HashMap<String, String>,
  body: &[u8],
) -> Result<(), String> {
  let payload: Value = serde_json::from_slice(body).unwrap_or_else(|_| json!({}));
  let prompt = payload
    .get("prompt")
    .and_then(|v| v.as_str())
    .unwrap_or("")
    .trim()
    .to_string();
  if prompt.is_empty() {
    return write_json(
      stream,
      "400 Bad Request",
      &json!({ "error": { "message": "prompt 不能为空" } }),
    )
    .await;
  }
  let mut selected_accounts = parse_selection_header(headers, "x-muse-pool-accounts");
  selected_accounts.extend(parse_selection_body(&payload, "pool_accounts"));
  let mut selected_groups = parse_selection_header(headers, "x-muse-pool-groups");
  selected_groups.extend(parse_selection_body(&payload, "pool_groups"));
  let pinned = payload.get("account").and_then(|v| v.as_str());

  let (accounts, groups) = ctx.mgr.magpie_pool_snapshot().await;
  if accounts.is_empty() {
    return write_json(
      stream,
      "400 Bad Request",
      &json!({ "error": { "message": "Magpie 号池为空：请在叠号设置里勾选账号加入号池" } }),
    )
    .await;
  }
  let scope = match resolve_selection(
    &accounts,
    &groups,
    &selected_accounts,
    &selected_groups,
    pinned,
  ) {
    Ok(scope) => scope,
    Err(err) => {
      return write_json(
        stream,
        "400 Bad Request",
        &json!({ "error": { "message": err } }),
      )
      .await;
    }
  };

  let idem_key = headers.get("idempotency-key").cloned()
    .or_else(|| payload.get("idempotency_key").and_then(|v| v.as_str()).map(str::to_string))
    .filter(|k| !k.trim().is_empty());
  if let Some(key) = &idem_key {
    let existing = ctx.state.idempotency.lock().ok()
      .and_then(|map| map.get(key).cloned());
    if let Some(existing) = existing {
      let status = ctx.state.tasks.lock().ok()
        .and_then(|t| t.get(&existing).map(|t| t.status.clone()))
        .unwrap_or_else(|| "queued".to_string());
      return write_json(stream, "202 Accepted", &json!({
        "id": existing, "jobId": existing, "object": "video",
        "status": status, "deduplicated": true,
      })).await;
    }
  }
  let id = format!("vid_{}", uuid::Uuid::new_v4().simple());
  let task = BridgeTask {
    id: id.clone(),
    status: "queued".to_string(),
    account_alias: None,
    account_uuid: None,
    prompt,
    seconds: payload.get("seconds").and_then(|v| v.as_f64()),
    size: payload
      .get("size")
      .and_then(|v| v.as_str())
      .map(str::to_string),
    segment: payload.get("segment").cloned(),
    media_local_path: None,
    media_url: None,
    mime_type: None,
    text: None,
    error: None,
    created_at_ms: now_ms(),
  };
  let input_reference = payload
    .get("input_reference")
    .and_then(|v| v.as_str())
    .map(str::to_string);
  if let Ok(mut tasks) = ctx.state.tasks.lock() {
    tasks.insert(id.clone(), task.clone());
  }
  if let Some(key) = &idem_key {
    if let Ok(mut map) = ctx.state.idempotency.lock() {
      map.insert(key.clone(), id.clone());
    }
  }
  let ctx_run = ctx.clone();
  tauri::async_runtime::spawn(async move {
    run_task(ctx_run, task, scope, input_reference).await;
  });
  write_json(
    stream,
    "202 Accepted",
    &json!({ "id": id, "jobId": id, "object": "video", "status": "queued" }),
  )
  .await
}

fn update_task(state: &BridgeState, id: &str, f: impl FnOnce(&mut BridgeTask)) {
  if let Ok(mut tasks) = state.tasks.lock() {
    if let Some(task) = tasks.get_mut(id) {
      f(task);
    }
  }
}

const MAX_GLOBAL_RUNNING: usize = 4;

async fn run_task(ctx: ConnCtx, task: BridgeTask, scope: Vec<String>, input_reference: Option<String>) {
  // 全局限流：同时运行任务封顶，其余排队（每账号并发1在选号时另行保证）。
  loop {
    let acquired = ctx.state.running.lock().map(|mut n| {
      if *n < MAX_GLOBAL_RUNNING { *n += 1; true } else { false }
    }).unwrap_or(false);
    if acquired { break; }
    tokio::time::sleep(Duration::from_secs(2)).await;
  }
  run_task_inner(&ctx, &task, &scope, &input_reference).await;
  if let Ok(mut n) = ctx.state.running.lock() {
    *n = n.saturating_sub(1);
  }
}

async fn run_task_inner(ctx: &ConnCtx, task: &BridgeTask, scope: &[String], input_reference: &Option<String>) {
  let task = task.clone();
  let scope = scope.to_vec();
  let input_reference = input_reference.clone();
  let ctx = ctx.clone();
  let mut last_error = String::new();
  for attempt in 0..=MAX_RETRIES {
    // 等一个可用账号（全忙/全冷却时排队等待，任务状态保持 queued）。
    let queue_deadline = tokio::time::Instant::now() + Duration::from_secs(30 * 60);
    let account = loop {
      let (accounts, _) = ctx.mgr.magpie_pool_snapshot().await;
      let picked = {
        let busy = ctx.state.busy.lock().map(|g| g.clone()).unwrap_or_default();
        let cooldown = ctx
          .state
          .cooldown_until_ms
          .lock()
          .map(|g| g.clone())
          .unwrap_or_default();
        let last_used = ctx
          .state
          .last_used_ms
          .lock()
          .map(|g| g.clone())
          .unwrap_or_default();
        pick_account(&accounts, &scope, &busy, &cooldown, &last_used, now_ms())
          .cloned()
      };
      if let Some(acc) = picked {
        // 原子占位：并发任务可能同时挑中同一账号，占位失败就重挑。
        let claimed = ctx
          .state
          .busy
          .lock()
          .map(|mut busy| busy.insert(acc.uuid.clone()))
          .unwrap_or(false);
        if claimed {
          break acc;
        }
        continue;
      }
      // 范围内没有任何已登录账号时直接失败，不空等。
      let any_ready = accounts
        .iter()
        .any(|a| scope.iter().any(|u| u == &a.uuid) && a.ready);
      if !any_ready {
        last_error = "所选账号均未登录或不在号池中".to_string();
        break_loop_fail(&ctx, &task, &last_error);
        return;
      }
      if tokio::time::Instant::now() >= queue_deadline {
        last_error = "排队超时：所选账号长期忙碌、冷却或额度耗尽".to_string();
        break_loop_fail(&ctx, &task, &last_error);
        return;
      }
      tokio::time::sleep(Duration::from_secs(3)).await;
    };

    update_task(&ctx.state, &task.id, |t| {
      t.status = "running".to_string();
      t.account_alias = Some(account.alias.clone());
      t.account_uuid = Some(account.uuid.clone());
    });
    if let Ok(mut last) = ctx.state.last_used_ms.lock() {
      last.insert(account.uuid.clone(), now_ms());
    }

    let attachments = input_reference
      .as_deref()
      .and_then(data_url_attachment)
      .into_iter()
      .collect::<Vec<_>>();
    let message = task_message(&task, input_reference.as_deref());
    let result = ctx
      .mgr
      .send_magpie_task(&ctx.app, &account.uuid, &message, attachments, TASK_TIMEOUT)
      .await;

    if let Ok(mut busy) = ctx.state.busy.lock() {
      busy.remove(&account.uuid);
    }

    match result {
      Ok(reply) => {
        let video = reply.media.iter().find(|m| {
          m.kind == "video"
            || m.mime_type
              .as_deref()
              .map(|mime| mime.starts_with("video/"))
              .unwrap_or(false)
        });
        if let Some(media) = video {
          let local_path = media.local_path.clone();
          let media_url = if media.url.trim().is_empty() {
            None
          } else {
            Some(media.url.clone())
          };
          let mime = media.mime_type.clone();
          update_task(&ctx.state, &task.id, |t| {
            t.status = "completed".to_string();
            t.media_local_path = local_path;
            t.media_url = media_url;
            t.mime_type = mime;
            t.text = Some(reply.text.clone());
            t.error = None;
          });
          return;
        }
        // 纯文本回复：额度类文案冷却换号，其余也换号重试，耗尽后如实失败。
        last_error = if reply.text.trim().is_empty() {
          "账号回复里没有视频".to_string()
        } else {
          format!("账号回复里没有视频：{}", reply.text.trim())
        };
        cool_down(&ctx.state, &account.uuid, &last_error);
      }
      Err(err) => {
        last_error = err;
        cool_down(&ctx.state, &account.uuid, &last_error);
      }
    }
    if attempt < MAX_RETRIES {
      update_task(&ctx.state, &task.id, |t| {
        t.status = "queued".to_string();
        t.error = Some(format!("第 {} 次尝试失败，换号重试：{last_error}", attempt + 1));
      });
    }
  }
  break_loop_fail(&ctx, &task, &last_error);
}

fn break_loop_fail(ctx: &ConnCtx, task: &BridgeTask, error: &str) {
  update_task(&ctx.state, &task.id, |t| {
    t.status = "failed".to_string();
    t.error = Some(error.to_string());
  });
}

fn cool_down(state: &BridgeState, uuid: &str, error: &str) {
  let span = if is_quota_error(error) {
    QUOTA_COOLDOWN_MS
  } else {
    FAIL_COOLDOWN_MS
  };
  if let Ok(mut cooldown) = state.cooldown_until_ms.lock() {
    cooldown.insert(uuid.to_string(), now_ms().saturating_add(span));
  }
}

fn data_url_attachment(
  reference: &str,
) -> Option<crate::protocol_client::DirectUploadAttachment> {
  let rest = reference.strip_prefix("data:")?;
  let (mime, b64) = rest.split_once(";base64,")?;
  Some(crate::protocol_client::DirectUploadAttachment {
    name: "reference".to_string(),
    mime_type: mime.to_string(),
    data_base64: b64.to_string(),
    size: b64.len() * 3 / 4,
    local_path: None,
    extracted_text: None,
  })
}

async fn resolve_media_file(ctx: &ConnCtx, task: &BridgeTask) -> Option<PathBuf> {
  let local = task.media_local_path.as_deref()?.trim();
  if local.is_empty() {
    return None;
  }
  let path = PathBuf::from(local);
  if path.is_absolute() {
    return path.exists().then_some(path);
  }
  let candidate = ctx
    .mgr
    .magpie_app_data_dir()
    .await
    .join("media_cache")
    .join(local);
  candidate.exists().then_some(candidate)
}

async fn video_content(stream: &mut TcpStream, ctx: &ConnCtx, id: &str) -> Result<(), String> {
  let task = ctx.state.tasks.lock().ok().and_then(|t| t.get(id).cloned());
  let Some(task) = task else {
    return write_json(
      stream,
      "404 Not Found",
      &json!({ "error": { "message": format!("任务 {id} 不存在") } }),
    )
    .await;
  };
  if task.status != "completed" {
    return write_json(
      stream,
      "409 Conflict",
      &json!({ "error": { "message": format!("任务尚未完成（{}）", task.status) }, "status": task.status }),
    )
    .await;
  }
  if let Some(path) = resolve_media_file(ctx, &task).await {
    // 流式回文件，不整段读进内存，也不把本地绝对路径暴露给 agent。
    match tokio::fs::File::open(&path).await {
      Ok(mut file) => {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
        let mime = task.mime_type.as_deref().unwrap_or("video/mp4");
        let head = format!(
          "HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.map_err(|e| e.to_string())?;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
          let n = file.read(&mut buf).await.map_err(|e| e.to_string())?;
          if n == 0 { break; }
          stream.write_all(&buf[..n]).await.map_err(|e| e.to_string())?;
        }
        let _ = stream.flush().await;
        return Ok(());
      }
      Err(err) => {
        return write_json(
          stream,
          "500 Internal Server Error",
          &json!({ "error": { "message": format!("读取成片失败: {err}") } }),
        )
        .await;
      }
    }
  }
  if let Some(url) = task.media_url.as_deref().filter(|u| u.starts_with("http")) {
    // 本地缓存缺失时尝试直取远程成片（公开链接才行，失败如实报错）。
    match reqwest::get(url).await {
      Ok(resp) if resp.status().is_success() => {
        if let Ok(bytes) = resp.bytes().await {
          let mime = task.mime_type.as_deref().unwrap_or("video/mp4");
          return write_response(stream, "200 OK", mime, &bytes).await;
        }
      }
      _ => {}
    }
  }
  write_json(
    stream,
    "404 Not Found",
    &json!({ "error": { "message": "成片文件不在本地缓存中" }, "media_url": task.media_url }),
  )
  .await
}

async fn assemble_videos(stream: &mut TcpStream, ctx: &ConnCtx, body: &[u8]) -> Result<(), String> {
  let payload: Value = serde_json::from_slice(body).unwrap_or_else(|_| json!({}));
  let segment_ids: Vec<String> = payload
    .get("segment_ids")
    .and_then(|v| v.as_array())
    .map(|arr| {
      arr.iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
    })
    .unwrap_or_default();
  if segment_ids.len() < 2 {
    return write_json(
      stream,
      "400 Bad Request",
      &json!({ "error": { "message": "assemble 至少需要 2 个 segment_ids" } }),
    )
    .await;
  }
  // 按段号拼接：调用方顺序不可靠时以任务记录的 segment.index 为准。
  let mut segment_ids = segment_ids;
  segment_ids.sort_by_key(|id| {
    ctx.state.tasks.lock().ok()
      .and_then(|t| t.get(id).and_then(|task| task.segment.as_ref()
        .and_then(|seg| seg.get("index")).and_then(|v| v.as_u64())))
      .unwrap_or(u64::MAX)
  });
  let mut segment_files: Vec<PathBuf> = Vec::new();
  let mut segment_report: Vec<Value> = Vec::new();
  for id in &segment_ids {
    let task = ctx.state.tasks.lock().ok().and_then(|t| t.get(id).cloned());
    match task {
      Some(task) if task.status == "completed" => {
        match resolve_media_file(ctx, &task).await {
          Some(path) => {
            segment_report.push(json!({ "id": id, "status": "completed", "url": format!("http://127.0.0.1:{}/v1/videos/{id}/content", ctx.port) }));
            segment_files.push(path);
          }
          None => segment_report.push(json!({ "id": id, "status": "completed", "error": "分段文件不在本地缓存，无法拼接" })),
        }
      }
      Some(task) => segment_report.push(json!({ "id": id, "status": task.status, "error": task.error })),
      None => segment_report.push(json!({ "id": id, "status": "missing" })),
    }
  }
  if segment_files.len() != segment_ids.len() {
    return write_json(
      stream,
      "409 Conflict",
      &json!({
        "error": { "message": "分段未全部就绪或文件缺失，未拼接" },
        "segments": segment_report,
      }),
    )
    .await;
  }

  let assembled_id = format!("vid_{}", uuid::Uuid::new_v4().simple());
  let cache_dir = ctx.mgr.magpie_app_data_dir().await.join("media_cache");
  let _ = tokio::fs::create_dir_all(&cache_dir).await;
  let output = cache_dir.join(format!("magpie-assembled-{assembled_id}.mp4"));
  match ffmpeg_concat(&segment_files, &output).await {
    Ok(()) => {
      if let Some(download_dir) = ctx.mgr.magpie_download_directory().await {
        let _ = tokio::fs::create_dir_all(&download_dir).await;
        let _ = tokio::fs::copy(
          &output,
          download_dir.join(format!("magpie-{assembled_id}.mp4")),
        )
        .await;
      }
      let task = BridgeTask {
        id: assembled_id.clone(),
        status: "completed".to_string(),
        account_alias: None,
        account_uuid: None,
        prompt: payload
          .get("prompt")
          .and_then(|v| v.as_str())
          .unwrap_or("")
          .to_string(),
        seconds: payload.get("seconds").and_then(|v| v.as_f64()),
        size: None,
        segment: None,
        media_local_path: Some(output.to_string_lossy().to_string()),
        media_url: None,
        mime_type: Some("video/mp4".to_string()),
        text: Some(format!("已拼接 {} 个分段", segment_files.len())),
        error: None,
        created_at_ms: now_ms(),
      };
      if let Ok(mut tasks) = ctx.state.tasks.lock() {
        tasks.insert(assembled_id.clone(), task.clone());
      }
      write_json(stream, "200 OK", &task.to_json(ctx.port)).await
    }
    Err(err) => {
      // 无 ffmpeg / 拼接失败降级：按分段顺序生成 m3u8 播放列表并如实说明，
      // 不假装拼成了单个 mp4；分段文件清单在 segments 里。
      let mut playlist = String::from("#EXTM3U\n#EXT-X-VERSION:3\n");
      for id in &segment_ids {
        let secs = ctx.state.tasks.lock().ok()
          .and_then(|t| t.get(id).and_then(|task| task.seconds))
          .unwrap_or(30.0);
        playlist.push_str(&format!(
          "#EXTINF:{secs:.1},\nhttp://127.0.0.1:{}/v1/videos/{id}/content\n", ctx.port));
      }
      playlist.push_str("#EXT-X-ENDLIST\n");
      let list_name = format!("magpie-playlist-{assembled_id}.m3u8");
      let _ = tokio::fs::write(cache_dir.join(&list_name), &playlist).await;
      let task = BridgeTask {
        id: assembled_id.clone(),
        status: "completed".to_string(),
        account_alias: None,
        account_uuid: None,
        prompt: payload.get("prompt").and_then(|v| v.as_str()).unwrap_or("").to_string(),
        seconds: payload.get("seconds").and_then(|v| v.as_f64()),
        size: None,
        segment: None,
        media_local_path: Some(list_name),
        media_url: None,
        mime_type: Some("application/vnd.apple.mpegurl".to_string()),
        text: Some(format!("本机无可用 ffmpeg 或拼接失败（{err}），未拼成单个 mp4；返回按顺序播放各分段的 m3u8 播放列表。")),
        error: None,
        created_at_ms: now_ms(),
      };
      if let Ok(mut tasks) = ctx.state.tasks.lock() {
        tasks.insert(assembled_id.clone(), task.clone());
      }
      let mut body = task.to_json(ctx.port);
      body["segments"] = json!(segment_report);
      body["assembled"] = json!(false);
      write_json(stream, "200 OK", &body).await
    }
  }
}

/// 随包 sidecar 优先（与 exe 同目录的 ffmpeg，便携版/安装包自带），
/// 其次开发目录 binaries/，最后 PATH。主人不需要自己装 ffmpeg。
pub fn resolve_ffmpeg_binary() -> Option<PathBuf> {
  #[cfg(windows)]
  let exe_name = "ffmpeg.exe";
  #[cfg(not(windows))]
  let exe_name = "ffmpeg";
  if let Ok(cur) = std::env::current_exe() {
    if let Some(dir) = cur.parent() {
      let bundled = dir.join(exe_name);
      if bundled.is_file() { return Some(bundled); }
    }
  }
  let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
  for name in [exe_name.to_string(), "ffmpeg-x86_64-pc-windows-msvc.exe".to_string(),
               "ffmpeg-aarch64-apple-darwin".to_string(), "ffmpeg-x86_64-apple-darwin".to_string()] {
    let dev = manifest.join("binaries").join(name);
    if dev.is_file() { return Some(dev); }
  }
  if let Some(path_var) = std::env::var_os("PATH") {
    for dir in std::env::split_paths(&path_var) {
      let cand = dir.join(exe_name);
      if cand.is_file() { return Some(cand); }
    }
  }
  None
}

/// ffmpeg concat 拼接并统一转码（1280x720 / 30fps / H.264 + AAC），
/// 保证不同账号出的分段参数不一致也能拼。ffmpeg 不可用时如实报错。
async fn ffmpeg_concat(files: &[PathBuf], output: &PathBuf) -> Result<(), String> {
  let list_path = output.with_extension("concat.txt");
  let mut list = String::new();
  for file in files {
    let escaped = file.to_string_lossy().replace('\'', "'\\''");
    list.push_str(&format!("file '{escaped}'\n"));
  }
  tokio::fs::write(&list_path, list)
    .await
    .map_err(|e| e.to_string())?;
  let result = tokio::process::Command::new(resolve_ffmpeg_binary().unwrap_or_else(|| PathBuf::from("ffmpeg")))
    .args([
      "-y",
      "-f",
      "concat",
      "-safe",
      "0",
      "-i",
    ])
    .arg(&list_path)
    .args([
      "-vf",
      "scale=1280:720:force_original_aspect_ratio=decrease,pad=1280:720:(ow-iw)/2:(oh-ih)/2,fps=30",
      "-c:v",
      "libx264",
      "-preset",
      "medium",
      "-crf",
      "20",
      "-c:a",
      "aac",
      "-movflags",
      "+faststart",
    ])
    .arg(output)
    .output()
    .await;
  let _ = tokio::fs::remove_file(&list_path).await;
  match result {
    Ok(out) if out.status.success() && output.exists() => Ok(()),
    Ok(out) => Err(format!(
      "ffmpeg 退出码 {:?}: {}",
      out.status.code(),
      String::from_utf8_lossy(&out.stderr)
        .lines()
        .last()
        .unwrap_or("")
    )),
    Err(err) => Err(format!("无法运行 ffmpeg（请确认已安装并在 PATH 中）: {err}")),
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn acc(alias: &str, quota: Option<u8>) -> MagpiePoolAccount {
    MagpiePoolAccount {
      uuid: format!("uuid-{alias}"),
      alias: alias.to_string(),
      ready: true,
      max_video_seconds: 30,
      quota_percent: quota,
    }
  }

  #[test]
  fn selection_expands_groups_and_rejects_unknown() {
    let accounts = vec![acc("甲", Some(10)), acc("乙", Some(20)), acc("丙", Some(30))];
    let groups = vec![MagpiePoolGroup {
      name: "视频组".to_string(),
      member_aliases: vec!["甲".into(), "乙".into()],
      member_uuids: vec!["uuid-甲".into(), "uuid-乙".into()],
    }];
    let scope = resolve_selection(&accounts, &groups, &["丙".into()], &["视频组".into()], None)
      .unwrap();
    assert_eq!(scope.len(), 3);
    let pinned = resolve_selection(&accounts, &groups, &[], &[], Some("乙")).unwrap();
    assert_eq!(pinned, vec!["uuid-乙".to_string()]);
    let all = resolve_selection(&accounts, &groups, &[], &[], None).unwrap();
    assert_eq!(all.len(), 3);
    let err = resolve_selection(&accounts, &groups, &["丁".into()], &["不存在组".into()], None)
      .unwrap_err();
    assert!(err.contains("丁") && err.contains("@不存在组"));
  }

  #[test]
  fn pick_prefers_idle_low_quota_and_respects_cooldown() {
    let accounts = vec![acc("甲", Some(80)), acc("乙", Some(10)), acc("丙", Some(10))];
    let scope: Vec<String> = accounts.iter().map(|a| a.uuid.clone()).collect();
    let busy: HashSet<String> = ["uuid-乙".to_string()].into_iter().collect();
    let picked = pick_account(&accounts, &scope, &busy, &HashMap::new(), &HashMap::new(), 1000)
      .unwrap();
    assert_eq!(picked.alias, "丙");
    let cooldown: HashMap<String, u64> = [("uuid-丙".to_string(), 9999)].into_iter().collect();
    let picked = pick_account(&accounts, &scope, &busy, &cooldown, &HashMap::new(), 1000).unwrap();
    assert_eq!(picked.alias, "甲");
  }

  #[test]
  fn health_shape_matches_plugin_contract() {
    let accounts = vec![acc("甲", Some(40))];
    let groups = vec![MagpiePoolGroup {
      name: "视频组".into(),
      member_aliases: vec!["甲".into()],
      member_uuids: vec!["uuid-甲".into()],
    }];
    let payload = health_payload(&accounts, &groups, &HashSet::new(), 2);
    assert_eq!(payload["app"], "diehao");
    assert_eq!(payload["kind"], "magpie-bridge");
    assert_eq!(payload["queue"], 2);
    assert_eq!(payload["accounts"][0]["topic"], "magpie-muse");
    assert_eq!(payload["accounts"][0]["maxVideoSeconds"], 30);
    assert_eq!(payload["accounts"][0]["quotaPercent"], 40);
    assert_eq!(payload["groups"][0]["members"][0], "甲");
    // health 不应泄露 uuid
    assert!(!payload.to_string().contains("uuid-甲"));
  }

  #[test]
  fn quota_error_detection_and_percent_decode() {
    assert!(is_quota_error("额度已用完"));
    assert!(is_quota_error("Rate limit exceeded"));
    assert!(!is_quota_error("网络抖动"));
    assert_eq!(percent_decode("%E5%B0%8F%E5%8F%B7%E4%B8%80"), "小号一");
  }

  /// 契约测试：apiVersion/capabilities/compat 形状，字段只增不删。
  /// 旧插件忽略未知字段、新插件按 capabilities 降级，靠的就是这些字段稳定。
  #[test]
  fn health_contract_versioning() {
    let payload = health_payload(&[], &[], &HashSet::new(), 0);
    assert_eq!(payload["apiVersion"], 1);
    assert_eq!(payload["capabilities"]["assemble"], true);
    assert_eq!(payload["capabilities"]["groups"], true);
    assert_eq!(payload["capabilities"]["segments"], true);
    assert_eq!(payload["compat"]["pairingSchema"], 1);
    assert!(payload["bridgeVersion"].is_string());
    assert!(payload["version"].is_string());
    assert!(payload["accounts"].is_array());
    assert!(payload["groups"].is_array());
  }

  /// 旧配对文件（无 schema / 带未知字段）仍可解析：serde default + 忽略未知字段。
  #[test]
  fn own_config_tolerates_old_and_unknown_fields() {
    let old: crate::session_manager::MagpieOwnConfigForTest =
      serde_json::from_str(r#"{"bridge":{"enabled":true,"port":19733,"token":"x","future":1},"unknown":true}"#)
        .unwrap();
    assert!(old.bridge.enabled);
    assert_eq!(old.bridge.port, 19733);
    let empty: crate::session_manager::MagpieOwnConfigForTest =
      serde_json::from_str("{}").unwrap();
    assert!(!empty.bridge.enabled);
  }
}
