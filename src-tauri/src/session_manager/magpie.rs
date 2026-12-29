use super::*;

/// Magpie 号池账号快照（给 magpie_bridge 用，不含任何凭据）。
#[derive(Debug, Clone)]
pub struct MagpiePoolAccount {
  pub uuid: String,
  pub alias: String,
  pub ready: bool,
  pub max_video_seconds: u32,
  pub quota_percent: Option<u8>,
}

#[derive(Debug, Clone)]
pub struct MagpiePoolGroup {
  pub name: String,
  pub member_aliases: Vec<String>,
  pub member_uuids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct MagpieTaskReply {
  pub text: String,
  pub media: Vec<GroupMediaAttachment>,
  pub thread_url: Option<String>,
}

pub const MAGPIE_DEFAULT_MAX_VIDEO_SECONDS: u32 = 30;


/// 桥自己的配置文件（app data/magpie-bridge-config.json）为准：
/// 号池勾选、单段秒数、桥开关/端口/token 都存这里，不依赖叠号账号数据结构。
/// AccountRecord 上的 magpie_pool/max_video_seconds 只作镜像兼容（serde default）。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct MagpieOwnConfig {
  pub schema: u32,
  pub bridge: crate::storage::MagpieBridgeConfig,
  pub accounts: std::collections::HashMap<String, MagpieOwnAccount>,
}
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct MagpieOwnAccount {
  pub joined: bool,
  pub max_video_seconds: Option<u32>,
}
pub fn magpie_own_config_path(app_data_dir: &std::path::Path) -> PathBuf {
  app_data_dir.join("magpie-bridge-config.json")
}
pub fn load_magpie_own_config(app_data_dir: &std::path::Path) -> Option<MagpieOwnConfig> {
  let raw = std::fs::read_to_string(magpie_own_config_path(app_data_dir)).ok()?;
  serde_json::from_str(&raw).ok()
}
pub fn save_magpie_own_config(app_data_dir: &std::path::Path, cfg: &MagpieOwnConfig) {
  let mut cfg = cfg.clone();
  cfg.schema = 1;
  if let Ok(raw) = serde_json::to_string_pretty(&cfg) {
    let path = magpie_own_config_path(app_data_dir);
    let tmp = app_data_dir.join(".magpie-bridge-config.json.tmp");
    if std::fs::write(&tmp, raw).is_ok() {
      restrict_file_permissions(&tmp);
      if std::fs::rename(&tmp, &path).is_ok() {
        restrict_file_permissions(&path);
      }
    }
  }
}
/// 配对文件 magpie-bridge.json {schema,port,token}：插件自动读取，零复制。
/// 桥关闭时删除，避免插件连到已停的桥。
pub fn write_magpie_pairing(app_data_dir: &std::path::Path, cfg: &crate::storage::MagpieBridgeConfig) {
  let path = app_data_dir.join("magpie-bridge.json");
  if !cfg.enabled {
    let _ = std::fs::remove_file(&path);
    return;
  }
  let body = serde_json::json!({
    "schema": 1, "app": "diehao", "kind": "magpie-bridge",
    "port": cfg.port, "token": cfg.token,
    "endpoint": format!("http://127.0.0.1:{}/v1", cfg.port),
  });
  // 原子落盘：先写临时文件收紧权限再 rename，插件不会读到半截文件。
  let tmp = app_data_dir.join(".magpie-bridge.json.tmp");
  if std::fs::write(&tmp, body.to_string()).is_ok() {
    restrict_file_permissions(&tmp);
    if std::fs::rename(&tmp, &path).is_ok() {
      restrict_file_permissions(&path);
    }
  }
}
fn restrict_file_permissions(path: &std::path::Path) {
  #[cfg(unix)]
  {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
  }
  #[cfg(windows)]
  {
    // 尽力收紧：只留当前用户完全控制（失败不阻断，文件本就在用户 app data 下）。
    if let Ok(user) = std::env::var("USERNAME") {
      let _ = std::process::Command::new("icacls")
        .arg(path).args(["/inheritance:r", "/grant:r", &format!("{user}:F")])
        .output();
    }
  }
}

impl SessionManager {
  /// 已加入号池的 Muse 账号 + 只含已加入成员的分组。
  pub async fn magpie_pool_snapshot(&self) -> (Vec<MagpiePoolAccount>, Vec<MagpiePoolGroup>) {
    let locked = self.inner.lock().await;
    let own = load_magpie_own_config(&locked.app_data_dir);
    let joined_of = |a: &AccountRecord| -> Option<Option<u32>> {
      match &own {
        Some(cfg) => cfg.accounts.get(&a.uuid).and_then(|c| {
          if c.joined { Some(c.max_video_seconds) } else { None }
        }),
        None => {
          if a.magpie_pool { Some(a.max_video_seconds) } else { None }
        }
      }
    };
    let accounts: Vec<MagpiePoolAccount> = locked
      .store
      .accounts
      .iter()
      .filter(|a| a.provider_id.is_muse())
      .filter_map(|a| {
        let secs = joined_of(a)?;
        Some(MagpiePoolAccount {
          uuid: a.uuid.clone(),
          alias: a.alias.clone(),
          ready: a.auth_state == AuthState::Authenticated,
          max_video_seconds: secs
            .filter(|n| *n > 0)
            .unwrap_or(MAGPIE_DEFAULT_MAX_VIDEO_SECONDS),
          quota_percent: a.quota_percent,
        })
      })
      .collect();
    let pool_uuids: HashSet<&str> = accounts.iter().map(|a| a.uuid.as_str()).collect();
    let alias_of = |uuid: &str| {
      accounts
        .iter()
        .find(|a| a.uuid == uuid)
        .map(|a| a.alias.clone())
    };
    let groups = locked
      .store
      .group_chats
      .iter()
      .filter_map(|g| {
        let member_uuids: Vec<String> = g
          .members
          .iter()
          .filter(|m| m.provider_id.is_muse() && pool_uuids.contains(m.uuid.as_str()))
          .map(|m| m.uuid.clone())
          .collect();
        if member_uuids.is_empty() {
          return None;
        }
        let member_aliases = member_uuids
          .iter()
          .filter_map(|u| alias_of(u))
          .collect::<Vec<_>>();
        Some(MagpiePoolGroup {
          name: g.name.clone(),
          member_aliases,
          member_uuids,
        })
      })
      .collect();
    (accounts, groups)
  }

  pub async fn magpie_app_data_dir(&self) -> PathBuf {
    self.inner.lock().await.app_data_dir.clone()
  }

  pub async fn magpie_download_directory(&self) -> Option<PathBuf> {
    self
      .inner
      .lock()
      .await
      .store
      .settings
      .download_directory
      .clone()
  }

  /// 给账号建固定 magpie-muse 旁聊（已存在则复用），不切换当前话题。
  /// 若 magpie-muse 正是当前话题则什么都不做（它已经在了）。
  pub async fn ensure_magpie_topic(&self, app: &AppHandle, uuid: &str) -> Result<(), String> {
    let uuid = normalize_uuid(uuid).ok_or_else(|| "无效的账号 UUID".to_string())?;
    let snap = {
      let mut locked = self.inner.lock().await;
      let acc = locked
        .store
        .accounts
        .iter()
        .find(|a| a.provider_id.is_muse() && a.uuid == uuid)
        .ok_or_else(|| "未找到对应的 Muse 账号".to_string())?;
      if !acc.magpie_pool {
        return Err("该账号未加入 Magpie 号池".to_string());
      }
      let pos = match locked.store.cue_direct_chats.iter().position(|c| {
        c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &ProviderId::muse()
          && c.account_uuid == uuid
      }) {
        Some(pos) => pos,
        None => {
          locked.store.cue_direct_chats.push(CueDirectChatRecord {
            provider_id: Some(ProviderId::muse()),
            account_uuid: uuid.clone(),
            thread_url: None,
            last_remote_event_id: None,
            active_topic_id: None,
            active_topic_title: None,
            archived_topics: Vec::new(),
            messages: Vec::new(),
          });
          locked.store.cue_direct_chats.len() - 1
        }
      };
      let chat = &mut locked.store.cue_direct_chats[pos];
      let is_active = chat.active_topic_id.as_deref() == Some(crate::storage::MAGPIE_TOPIC_ID);
      if !is_active
        && !chat
          .archived_topics
          .iter()
          .any(|t| t.id == crate::storage::MAGPIE_TOPIC_ID)
      {
        chat.archived_topics.push(DirectChatTopic {
          id: crate::storage::MAGPIE_TOPIC_ID.to_string(),
          title: crate::storage::MAGPIE_TOPIC_ID.to_string(),
          thread_url: None,
          last_remote_event_id: None,
          updated_at_ms: now_ms(),
          messages: Vec::new(),
        });
        locked.persist_metadata()?;
        self.mark_store_dirty();
      }
      Self::snapshot_from_locked(&locked)
    };
    self.emit_snapshot(app, &snap);
    Ok(())
  }

  /// 桥开启/账号加入时，给所有已加入账号补建 magpie-muse 旁聊。
  pub async fn ensure_magpie_topics_for_pool(self: &Arc<Self>, app: &AppHandle) {
    let (accounts, _) = self.magpie_pool_snapshot().await;
    for acc in accounts {
      if let Err(err) = self.ensure_magpie_topic(app, &acc.uuid).await {
        eprintln!("[magpie] ensure topic for {} failed: {err}", acc.alias);
      }
    }
  }

  /// 在账号的 magpie-muse 旁聊后台执行一条任务并等待回复完成。
  ///
  /// 不切换用户当前话题：消息直接追加进 archived 里的 magpie-muse topic，
  /// 复用 dispatch_direct_turn 发送管线；update_direct_reply 本来就会在
  /// archived_topics 里按 msg_id 找消息并回写该 topic 的 thread_url，
  /// 所以回复、媒体、thread_url 都落回 magpie-muse 旁聊。
  pub async fn send_magpie_task(
    self: &Arc<Self>,
    app: &AppHandle,
    uuid: &str,
    content: &str,
    attachments: Vec<crate::protocol_client::DirectUploadAttachment>,
    timeout: std::time::Duration,
  ) -> Result<MagpieTaskReply, String> {
    let uuid = normalize_uuid(uuid).ok_or_else(|| "无效的账号 UUID".to_string())?;
    self.ensure_magpie_topic(app, &uuid).await?;
    let key = AccountKey {
      provider_id: ProviderId::muse(),
      uuid: uuid.clone(),
    };
    let content = content.trim().to_string();
    if content.is_empty() && attachments.is_empty() {
      return Err("任务内容不能为空".to_string());
    }

    let (proxy_url, timezone, bound_thread, last_remote_event_id, context_prompt, user_msg_id, assistant_msg_id, snap) = {
      let mut locked = self.inner.lock().await;
      let acc = locked
        .store
        .accounts
        .iter()
        .find(|a| a.provider_id.is_muse() && a.uuid == uuid)
        .ok_or_else(|| "未找到对应的 Muse 账号".to_string())?
        .clone();
      if !acc.magpie_pool {
        return Err("该账号未加入 Magpie 号池".to_string());
      }
      if acc.auth_state != AuthState::Authenticated {
        return Err(format!("账号「{}」未登录", acc.alias));
      }
      let proxy_url = Self::resolve_account_effective_proxy(&locked.store, &acc)?;
      let timezone = acc.timezone.clone().or_else(|| {
        acc.proxy_pool_id.as_deref().and_then(|pid| {
          locked
            .store
            .proxy_pools
            .iter()
            .find(|p| p.id == pid)
            .and_then(|p| p.timezone.clone())
        })
      });
      let user_media = if attachments.is_empty() {
        Vec::new()
      } else {
        Self::cache_user_upload_attachments(&locked.app_data_dir, &attachments)?
      };
      let now = now_ms();
      let user_msg_id = Uuid::new_v4().hyphenated().to_string();
      let assistant_msg_id = Uuid::new_v4().hyphenated().to_string();
      let user_msg = GroupChatMessage {
        id: user_msg_id.clone(),
        role: "user".to_string(),
        sender: None,
        sender_name: "magpie".to_string(),
        content: content.clone(),
        created_at_ms: now,
        status: GroupReplyStatus::Done,
        targets: vec![key.clone()],
        error: None,
        stage_label: None,
        hop_depth: 0,
        auto_routed_channel: None,
        media: user_media,
        pending_approval: None,
        remote_id: None,
        note_actions: Vec::new(),
        reply_to_id: None,
        task: None,
      };
      let assistant_msg = GroupChatMessage {
        id: assistant_msg_id.clone(),
        role: "assistant".to_string(),
        sender: Some(key.clone()),
        sender_name: acc.alias.clone(),
        content: String::new(),
        created_at_ms: now.saturating_add(1),
        status: GroupReplyStatus::Sending,
        targets: Vec::new(),
        error: None,
        stage_label: Some("思考中…".to_string()),
        hop_depth: 0,
        auto_routed_channel: None,
        media: Vec::new(),
        pending_approval: None,
        remote_id: None,
        note_actions: Vec::new(),
        reply_to_id: None,
        task: None,
      };

      let chat = locked
        .store
        .cue_direct_chats
        .iter_mut()
        .find(|c| {
          c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &ProviderId::muse()
            && c.account_uuid == uuid
        })
        .ok_or_else(|| "未找到对应的直聊记录".to_string())?;
      // magpie-muse 可能是当前话题，也可能在 archived 里；两种都支持。
      let (bound_thread, last_remote_event_id, context_prompt) =
        if chat.active_topic_id.as_deref() == Some(crate::storage::MAGPIE_TOPIC_ID) {
          let ctx = Self::build_muse_direct_prompt(&chat.messages, &content);
          chat.messages.push(user_msg);
          chat.messages.push(assistant_msg);
          (chat.thread_url.clone(), chat.last_remote_event_id.clone(), ctx)
        } else {
          let topic = chat
            .archived_topics
            .iter_mut()
            .find(|t| t.id == crate::storage::MAGPIE_TOPIC_ID)
            .ok_or_else(|| "magpie-muse 旁聊不存在".to_string())?;
          let ctx = Self::build_muse_direct_prompt(&topic.messages, &content);
          topic.messages.push(user_msg);
          topic.messages.push(assistant_msg);
          topic.updated_at_ms = now;
          (
            topic.thread_url.clone(),
            topic.last_remote_event_id.clone(),
            ctx,
          )
        };
      locked.persist_metadata()?;
      self.mark_store_dirty();
      let snap = Self::snapshot_from_locked(&locked);
      (
        proxy_url,
        timezone,
        bound_thread,
        last_remote_event_id,
        context_prompt,
        user_msg_id,
        assistant_msg_id,
        snap,
      )
    };
    self.emit_snapshot(app, &snap);
    self.dispatch_direct_turn(
      app,
      key.clone(),
      proxy_url,
      timezone,
      None,
      content,
      attachments,
      bound_thread,
      last_remote_event_id,
      context_prompt,
      Some(user_msg_id),
      assistant_msg_id.clone(),
      true,
    );

    // 等待回复落定（Done / Error / NeedsAuth），超时如实报错给调度器换号。
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
      {
        let locked = self.inner.lock().await;
        if let Some(chat) = locked.store.cue_direct_chats.iter().find(|c| {
          c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &ProviderId::muse()
            && c.account_uuid == uuid
        }) {
          let found = chat
            .messages
            .iter()
            .find(|m| m.id == assistant_msg_id)
            .map(|m| (m.clone(), chat.thread_url.clone()))
            .or_else(|| {
              chat.archived_topics.iter().find_map(|t| {
                t.messages
                  .iter()
                  .find(|m| m.id == assistant_msg_id)
                  .map(|m| (m.clone(), t.thread_url.clone()))
              })
            });
          if let Some((msg, thread_url)) = found {
            match msg.status {
              GroupReplyStatus::Done => {
                return Ok(MagpieTaskReply {
                  text: msg.content.clone(),
                  media: msg.media.clone(),
                  thread_url,
                });
              }
              GroupReplyStatus::Error | GroupReplyStatus::NeedsAuth => {
                let reason = msg
                  .error
                  .clone()
                  .filter(|s| !s.trim().is_empty())
                  .unwrap_or_else(|| msg.content.clone());
                return Err(if reason.trim().is_empty() {
                  "账号回复失败".to_string()
                } else {
                  reason
                });
              }
              _ => {}
            }
          }
        }
      }
      if tokio::time::Instant::now() >= deadline {
        // 超时先取消原任务，避免调度器换号后原账号还在同一旁聊里继续生成、
        // 又被派新任务并发。取消信号与手动停止共用 direct_inflight_cancels。
        if let Ok(mut map) = self.direct_inflight_cancels.lock() {
          if let Some(tx) = map.remove(&(
            ProviderId::muse(),
            uuid.clone(),
            assistant_msg_id.clone(),
          )) {
            let _ = tx.send(());
          }
        }
        return Err(format!(
          "等待账号回复超时（{} 秒）",
          timeout.as_secs()
        ));
      }
      tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
  }

  #[cfg(desktop)]
  pub fn get_magpie_bridge_status(&self) -> crate::storage::MagpieBridgeStatus {
    self.magpie_bridge.status()
  }

  #[cfg(desktop)]
  pub async fn update_magpie_bridge(
    self: &Arc<Self>,
    app: &AppHandle,
    enabled: bool,
    port: u16,
    regenerate_token: bool,
  ) -> Result<(ManagerSnapshot, crate::storage::MagpieBridgeStatus), String> {
    if port < 1024 {
      return Err("端口号须在 1024 ~ 65535 之间".to_string());
    }
    let (next_cfg, snap) = {
      let mut locked = self.inner.lock().await;
      let mut cfg = load_magpie_own_config(&locked.app_data_dir)
        .map(|c| c.bridge)
        .unwrap_or_else(|| locked.store.settings.magpie_bridge.clone());
      cfg.enabled = enabled;
      cfg.port = port;
      if regenerate_token || cfg.token.trim().is_empty() {
        cfg.token = crate::browser_bridge::generate_bridge_token();
      }
      locked.store.settings.magpie_bridge = cfg.clone();
      let mut own = load_magpie_own_config(&locked.app_data_dir).unwrap_or_default();
      own.bridge = cfg.clone();
      save_magpie_own_config(&locked.app_data_dir, &own);
      locked.persist_metadata()?;
      self.mark_store_dirty();
      let snap = Self::snapshot_from_locked(&locked);
      (cfg, snap)
    };
    self.emit_snapshot(app, &snap);
    self
      .magpie_bridge
      .sync_with_config(Arc::clone(self), app.clone(), next_cfg)
      .await;
    Ok((snap, self.magpie_bridge.status()))
  }

  /// 勾选/取消账号加入 Magpie 号池，并设置单段秒数；加入时立即建旁聊。
  pub async fn set_account_magpie_pool(
    self: &Arc<Self>,
    app: &AppHandle,
    uuid: &str,
    joined: bool,
    max_video_seconds: Option<u32>,
  ) -> Result<ManagerSnapshot, String> {
    let uuid = normalize_uuid(uuid).ok_or_else(|| "无效的账号 UUID".to_string())?;
    let snap = {
      let mut locked = self.inner.lock().await;
      let acc = locked
        .store
        .accounts
        .iter_mut()
        .find(|a| a.provider_id.is_muse() && a.uuid == uuid)
        .ok_or_else(|| "未找到对应的 Muse 账号".to_string())?;
      acc.magpie_pool = joined;
      if let Some(secs) = max_video_seconds {
        acc.max_video_seconds = if secs == 0 {
          None
        } else {
          Some(secs.clamp(1, 3600))
        };
      }
      let mut own = load_magpie_own_config(&locked.app_data_dir).unwrap_or_else(|| {
        // 首次写独立文件时从镜像字段迁移已有勾选。
        let mut seeded = MagpieOwnConfig::default();
        seeded.bridge = locked.store.settings.magpie_bridge.clone();
        for a in locked.store.accounts.iter().filter(|a| a.magpie_pool) {
          seeded.accounts.insert(a.uuid.clone(), MagpieOwnAccount {
            joined: true, max_video_seconds: a.max_video_seconds,
          });
        }
        seeded
      });
      let secs = locked.store.accounts.iter()
        .find(|a| a.uuid == uuid).and_then(|a| a.max_video_seconds);
      own.accounts.insert(uuid.clone(), MagpieOwnAccount {
        joined, max_video_seconds: secs,
      });
      save_magpie_own_config(&locked.app_data_dir, &own);
      locked.persist_metadata()?;
      self.mark_store_dirty();
      Self::snapshot_from_locked(&locked)
    };
    self.emit_snapshot(app, &snap);
    if joined {
      self.ensure_magpie_topic(app, &uuid).await?;
    }
    Ok(snap)
  }
}
