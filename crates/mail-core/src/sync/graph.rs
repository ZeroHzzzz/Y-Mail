//! 微软邮箱通过 Graph 分文件夹增量同步；续期链接只保存在本机设置表。
use super::state::SyncState;
use super::worker::{self, lock_store, Failure, WorkerContext};
use crate::graph::{self, Graph};
use mail_domain::{thread_key, Account, FolderKind};
use mail_store::{InboxFolder, NewMessage};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap, VecDeque};

struct RemoteFolder {
    id: String,
    name: String,
    parent: Option<String>,
    kind: FolderKind,
}

type FolderMap = HashMap<String, i64>;

async fn connect(ctx: &WorkerContext, account: &Account) -> Result<Graph, Failure> {
    if !graph::enabled(account) {
        return Err(Failure::internal("请检查微软 Graph 账号设置"));
    }
    let secret = worker::load_secret(ctx, account).await?;
    let route = crate::proxies::resolve_route_with(&ctx.store, ctx.secrets.as_ref(), account.proxy)
        .map_err(|_| Failure::internal("选择代理失败"))?;
    let mut api = Graph::new(secret, route);
    api.verify(&account.email).await?;
    Ok(api)
}

pub(super) async fn flush(ctx: &WorkerContext, account: &Account) -> Result<(), Failure> {
    let mut api = connect(ctx, account).await?;
    stars(ctx, &mut api).await
}

async fn stars(ctx: &WorkerContext, api: &mut Graph) -> Result<(), Failure> {
    let pending = lock_store(&ctx.store).list_pending_flags(ctx.account_id)?;
    for item in pending {
        if ctx.cancel.is_cancelled() {
            break;
        }
        let Some(identity) = lock_store(&ctx.store).gmail_identity(ctx.account_id, item.message_id)? else {
            continue;
        };
        let id = match api.resolve(identity).await {
            Ok(id) => id,
            Err(error) if graph::is_uncertain_identity(&error) => {
                tracing::warn!(account = ctx.account_id, "旧邮件尚未匹配，暂缓微软星标回写");
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        api.star(&id, item.flagged).await?;
        lock_store(&ctx.store).confirm_gmail_star(item.message_id, item.flagged)?;
    }
    Ok(())
}

pub(super) async fn run(
    ctx: &WorkerContext,
    account: &Account,
    mut attempt: Option<&mut u32>,
) -> Result<(), Failure> {
    loop {
        if ctx.cancel.is_cancelled() {
            return Ok(());
        }
        let mut api = connect(ctx, account).await?;
        let job = worker::start_job(ctx);
        let result = cycle(ctx, &mut api).await;
        if let Some(job) = job {
            worker::finish_job(ctx, job, result.is_ok(), 0, None);
        }
        let capped = result?;
        let Some(count) = attempt.as_deref_mut() else {
            return Ok(());
        };
        *count = 0;
        worker::set_status(
            ctx,
            SyncState::IdleWaiting,
            0,
            0,
            if capped {
                "已达本机容量上限"
            } else {
                "微软 Graph 收信，等待新邮件"
            },
        );
        if ctx.poll_interval.sleep(&ctx.cancel).await {
            return Ok(());
        }
    }
}

fn remote_folders(data: &[Value], special: &HashMap<String, FolderKind>) -> Result<Vec<RemoteFolder>, Failure> {
    data.iter()
        .map(|value| {
            let id = graph::remote_id(&value["id"])?;
            let name = value["displayName"]
                .as_str()
                .filter(|name| !name.trim().is_empty())
                .ok_or_else(|| Failure::internal("微软 Graph 未返回文件夹名称"))?;
            Ok(RemoteFolder {
                id: id.to_string(),
                name: name.to_string(),
                parent: value["parentFolderId"].as_str().map(str::to_owned),
                kind: special.get(id).copied().unwrap_or(FolderKind::Custom),
            })
        })
        .collect()
}

async fn list_folder_pages(
    api: &mut Graph,
    path: &str,
    all: &mut Vec<Value>,
) -> Result<(), Failure> {
    let mut next = Some(path.to_string());
    while let Some(path) = next.take() {
        let page = api.get(&path).await?;
        all.extend(
            page["value"]
                .as_array()
                .ok_or_else(|| Failure::internal("微软 Graph 未返回文件夹列表"))?
                .iter()
                .cloned(),
        );
        if all.len() > 10_000 {
            return Err(Failure::internal("微软邮箱文件夹数量超过安全上限"));
        }
        next = page["@odata.nextLink"]
            .as_str()
            .map(graph::next_path)
            .transpose()?;
    }
    Ok(())
}

async fn folders(ctx: &WorkerContext, api: &mut Graph) -> Result<FolderMap, Failure> {
    let mut special = HashMap::new();
    for (well_known, kind) in [
        ("inbox", FolderKind::Inbox),
        ("sentitems", FolderKind::Sent),
        ("drafts", FolderKind::Draft),
        ("deleteditems", FolderKind::Trash),
        ("junkemail", FolderKind::Junk),
    ] {
        if let Some(folder) = api
            .optional(&format!(
                "/v1.0/me/mailFolders/{well_known}?$select=id,displayName"
            ))
            .await?
        {
            special.insert(graph::remote_id(&folder["id"])?.to_string(), kind);
        }
    }

    let mut values = Vec::new();
    list_folder_pages(
        api,
        "/v1.0/me/mailFolders?$top=100&includeHiddenFolders=true&$select=id,displayName,parentFolderId,childFolderCount",
        &mut values,
    )
    .await?;
    let mut pending = VecDeque::new();
    for value in &values {
        if value["childFolderCount"].as_u64().unwrap_or_default() > 0 {
            pending.push_back(graph::remote_id(&value["id"])?.to_string());
        }
    }
    let mut requested = BTreeSet::new();
    while let Some(parent) = pending.pop_front() {
        if !requested.insert(parent.clone()) {
            continue;
        }
        let path = format!(
            "/v1.0/me/mailFolders/{}/childFolders?$top=100&includeHiddenFolders=true&$select=id,displayName,parentFolderId,childFolderCount",
            graph::segment(&parent)
        );
        let start = values.len();
        list_folder_pages(api, &path, &mut values).await?;
        for value in &values[start..] {
            if value["childFolderCount"].as_u64().unwrap_or_default() > 0 {
                pending.push_back(graph::remote_id(&value["id"])?.to_string());
            }
        }
    }

    let remotes = remote_folders(&values, &special)?;
    let by_id: HashMap<_, _> = remotes.iter().map(|folder| (folder.id.as_str(), folder)).collect();
    let mut result = HashMap::new();
    for folder in &remotes {
        let full_path = full_path(folder, &by_id, &mut BTreeSet::new())?;
        let id = lock_store(&ctx.store).upsert_folder(
                ctx.account_id,
                &full_path,
                &folder.id,
                "/",
                folder.kind,
            )?;
        result.insert(folder.id.clone(), id);
    }
    Ok(result)
}

fn full_path(
    folder: &RemoteFolder,
    by_id: &HashMap<&str, &RemoteFolder>,
    seen: &mut BTreeSet<String>,
) -> Result<String, Failure> {
    if !seen.insert(folder.id.clone()) {
        return Err(Failure::internal("微软 Graph 文件夹层级存在循环"));
    }
    let path = match folder.parent.as_deref().and_then(|id| by_id.get(id)) {
        Some(parent) => format!("{}/{}", full_path(parent, by_id, seen)?, folder.name),
        None => folder.name.clone(),
    };
    seen.remove(&folder.id);
    Ok(path)
}

fn recipient_list(value: &Value) -> String {
    Value::Array(
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|recipient| {
                let address = recipient["emailAddress"]["address"].as_str()?;
                Some(json!({
                    "name": recipient["emailAddress"]["name"].as_str().unwrap_or_default(),
                    "address": address,
                }))
            })
            .collect(),
    )
    .to_string()
}

fn metadata(account_id: i64, data: &Value, folder_id: i64) -> Result<NewMessage, Failure> {
    let from = &data["from"]["emailAddress"];
    let subject = data["subject"].as_str().unwrap_or_default().to_string();
    let message_id_header = data["internetMessageId"].as_str().unwrap_or_default().to_string();
    let date_utc = graph::received(data)?;
    Ok(NewMessage {
        account_id,
        folder_id,
        uid: 0,
        thread_key: thread_key(&subject, Some(&message_id_header)),
        message_id_header,
        subject,
        from_addr: from["address"].as_str().unwrap_or_default().to_string(),
        from_name: from["name"].as_str().unwrap_or_default().to_string(),
        to_json: recipient_list(&data["toRecipients"]),
        cc_json: recipient_list(&data["ccRecipients"]),
        date_utc,
        size: data["size"].as_u64().unwrap_or_default().min(u32::MAX as u64) as u32,
        is_read: data["isRead"].as_bool().unwrap_or(false),
        is_flagged: data["flag"]["flagStatus"] == "flagged",
        is_answered: false,
        is_draft: data["isDraft"].as_bool().unwrap_or(false),
        has_attachments: data["hasAttachments"].as_bool().unwrap_or(false),
    })
}

const MESSAGE_FIELDS: &str = "id,parentFolderId,internetMessageId,subject,from,toRecipients,ccRecipients,receivedDateTime,size,isRead,flag,hasAttachments,isDraft";

async fn pull(
    ctx: &WorkerContext,
    api: &mut Graph,
    map: &FolderMap,
    id: &str,
) -> Result<bool, Failure> {
    if !lock_store(&ctx.store).gmail_known(ctx.account_id, id)? {
        let (count, bytes) = lock_store(&ctx.store).account_message_totals(ctx.account_id)?;
        if count >= ctx.config.max_messages_per_account || bytes >= ctx.config.max_bytes_per_account {
            return Ok(true);
        }
    }
    let path = format!(
        "/v1.0/me/messages/{}?$select={MESSAGE_FIELDS}",
        graph::segment(id)
    );
    let Some(data) = api.optional(&path).await? else {
        lock_store(&ctx.store).remove_gmail_message(ctx.account_id, id)?;
        return Ok(false);
    };
    if graph::remote_id(&data["id"])? != id {
        return Err(Failure::internal("微软 Graph 邮件编号不匹配"));
    }
    let remote_folder = graph::remote_id(&data["parentFolderId"])?;
    let Some(folder_id) = map.get(remote_folder).copied() else {
        return Err(Failure::internal("微软 Graph 邮件所属文件夹未找到"));
    };
    let message = metadata(ctx.account_id, &data, folder_id)?;
    let contact = vec![(message.from_name.clone(), message.from_addr.clone())];
    let inserted = lock_store(&ctx.store).save_graph_message(id, message)?;
    if !inserted.is_empty() && !contact[0].1.is_empty() {
        lock_store(&ctx.store).upsert_contacts(&contact)?;
    }
    worker::enqueue_classify_ids(ctx, &inserted);
    Ok(false)
}

fn delta_key(account: i64, folder: &str) -> String {
    format!("microsoft.graph.delta.{account}.{folder}")
}

fn page_key(account: i64, folder: &str) -> String {
    format!("microsoft.graph.page.{account}.{folder}")
}

async fn sync_folder(
    ctx: &WorkerContext,
    api: &mut Graph,
    folder: &RemoteFolder,
    local_folder: i64,
    map: &FolderMap,
) -> Result<bool, Failure> {
    let delta_key = delta_key(ctx.account_id, &folder.id);
    let page_key = page_key(ctx.account_id, &folder.id);
    let mut retried_expired = false;
    loop {
        if ctx.cancel.is_cancelled() {
            return Ok(false);
        }
        let page = lock_store(&ctx.store).get_setting(&page_key)?.unwrap_or_default();
        let delta = lock_store(&ctx.store).get_setting(&delta_key)?;
        let path = if !page.is_empty() {
            graph::next_path(&page)?
        } else if let Some(delta) = delta {
            graph::next_path(&delta)?
        } else {
            format!(
                "/v1.0/me/mailFolders/{}/messages/delta?$top=50&$select={MESSAGE_FIELDS}",
                graph::segment(&folder.id)
            )
        };
        let data = match api.get(&path).await {
            Ok(data) => data,
            Err(error) if !retried_expired && graph::delta_expired(&error) => {
                lock_store(&ctx.store).set_setting(&delta_key, "")?;
                lock_store(&ctx.store).set_setting(&page_key, "")?;
                retried_expired = true;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let events = data["value"]
            .as_array()
            .ok_or_else(|| Failure::internal("微软 Graph 未返回邮件变化列表"))?;
        let mut changed = BTreeSet::new();
        for event in events {
            changed.insert(graph::remote_id(&event["id"])?.to_string());
        }
        for id in changed {
            if ctx.cancel.is_cancelled() {
                return Ok(false);
            }
            if pull(ctx, api, map, &id).await? {
                return Ok(true);
            }
        }
        if let Some(next) = data["@odata.nextLink"].as_str() {
            lock_store(&ctx.store).set_setting(&page_key, next)?;
            continue;
        }
        let delta = data["@odata.deltaLink"]
            .as_str()
            .ok_or_else(|| Failure::internal("微软 Graph 未返回增量续期链接"))?;
        lock_store(&ctx.store).set_setting(&delta_key, delta)?;
        lock_store(&ctx.store).set_setting(&page_key, "")?;
        lock_store(&ctx.store).touch_folder_synced_at(local_folder)?;
        return Ok(false);
    }
}

async fn cycle(ctx: &WorkerContext, api: &mut Graph) -> Result<bool, Failure> {
    worker::set_status(ctx, SyncState::Syncing, 0, 0, "正在通过微软 Graph 收信");
    let map = folders(ctx, api).await?;
    let remotes = {
        let saved = lock_store(&ctx.store).list_folders(ctx.account_id)?;
        let by_id: HashMap<String, InboxFolder> = saved
            .into_iter()
            .filter_map(|folder| folder.server_path.clone().map(|path| (path, folder)))
            .collect();
        map.iter()
            .filter_map(|(remote, local)| {
                by_id.get(remote).map(|folder| RemoteFolder {
                    id: remote.clone(),
                    name: folder.full_path.clone(),
                    parent: None,
                    kind: folder.kind,
                }).map(|remote_folder| (remote_folder, *local))
            })
            .collect::<Vec<_>>()
    };
    for (folder, local) in remotes {
        if ctx.cancel.is_cancelled() {
            return Ok(false);
        }
        if sync_folder(ctx, api, &folder, local, &map).await? {
            return Ok(true);
        }
    }
    stars(ctx, api).await?;
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn Graph 收件人转换保留名称与地址() {
        let result = recipient_list(&json!([{
            "emailAddress":{"name":"A","address":"a@example.com"}
        }]));
        assert_eq!(
            serde_json::from_str::<Value>(&result).unwrap(),
            json!([{"name":"A","address":"a@example.com"}])
        );
    }
}
