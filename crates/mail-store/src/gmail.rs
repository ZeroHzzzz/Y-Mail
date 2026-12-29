//! Gmail 的长编号跟随本地行，旧邮件按同账号、文件夹、信头和收件时间认领。
use crate::{NewMessage, Store, StoreError};
use rusqlite::{params, OptionalExtension};

pub struct GmailIdentity {
    pub remote: Option<String>,
    pub header: String,
    pub date: String,
}

impl Store {
    pub fn gmail_identity(&self, account: i64, local: i64) -> Result<Option<GmailIdentity>, StoreError> {
        Ok(self.conn().query_row(
            "SELECT gmail_id, COALESCE(message_id_header,''),date_utc FROM message WHERE account_id=?1 AND id=?2",
            params![account,local],|r|Ok(GmailIdentity{remote:r.get(0)?,header:r.get(1)?,date:r.get(2)?})).optional()?)
    }

    pub fn gmail_known(&self, account: i64, remote: &str) -> Result<bool, StoreError> {
        Ok(self.conn().query_row(
            "SELECT EXISTS(SELECT 1 FROM message WHERE account_id=?1 AND gmail_id=?2)",
            params![account, remote],
            |r| r.get(0),
        )?)
    }

    /// 一封信的多个标签一起落库。新行用本文件夹中未占用的本地序号，绝不向 IMAP 发送。
    pub fn save_gmail_message(
        &self,
        remote: &str,
        mut msg: NewMessage,
        folders: &[i64],
    ) -> Result<Vec<i64>, StoreError> {
        if folders.is_empty() || remote.is_empty() {
            return Err(StoreError::InvalidData("缺少邮件编号或文件夹".into()));
        }
        let tx = self.conn().unchecked_transaction()?;
        let mut inserted = Vec::new();
        let account = msg.account_id;
        let header = msg.message_id_header.trim().trim_matches(['<', '>']).to_string();
        let bracketed = format!("<{header}>");
        for &folder in folders {
            let known: Option<i64> = tx
                .query_row(
                    "SELECT id FROM message WHERE account_id=?1 AND folder_id=?2 AND gmail_id=?3",
                    params![account, folder, remote],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(id) = known {
                tx.execute(
                    "UPDATE message SET
                        thread_key=?2, message_id_header=?3, subject=?4, from_addr=?5, from_name=?6,
                        to_json=?7, cc_json=?8, date_utc=?9, size=?10, is_read=?11,
                        is_flagged=CASE WHEN flag_pending=0 THEN ?12 ELSE is_flagged END,
                        is_answered=?13, is_draft=?14, has_attachments=?15
                     WHERE id=?1",
                    params![
                        id,
                        msg.thread_key,
                        msg.message_id_header,
                        msg.subject,
                        msg.from_addr,
                        msg.from_name,
                        msg.to_json,
                        msg.cc_json,
                        msg.date_utc,
                        i64::from(msg.size),
                        i64::from(msg.is_read),
                        i64::from(msg.is_flagged),
                        i64::from(msg.is_answered),
                        i64::from(msg.is_draft),
                        i64::from(msg.has_attachments),
                    ],
                )?;
                continue;
            }
            let old: Option<i64> = if header.is_empty() {
                None
            } else {
                tx.query_row(
                    "SELECT MIN(id) FROM message WHERE account_id=?1 AND folder_id=?2
                  AND gmail_id IS NULL AND message_id_header IN (?3,?4)
                  AND unixepoch(date_utc)=unixepoch(?5) HAVING COUNT(*)=1",
                    params![account, folder, header, bracketed, msg.date_utc],
                    |r| r.get(0),
                )
                .optional()?
            };
            let id = if let Some(old) = old {
                old
            } else {
                msg.folder_id = folder;
                msg.uid = tx.query_row(
                    "SELECT COALESCE(MAX(uid),0)+1 FROM message WHERE folder_id=?1",
                    [folder],
                    |r| r.get(0),
                )?;
                let ids = Self::insert_rows(&tx, std::slice::from_ref(&msg))?;
                let id = *ids
                    .first()
                    .ok_or_else(|| StoreError::InvalidData("邮件编号冲突".into()))?;
                inserted.push(id);
                id
            };
            tx.execute("UPDATE message SET gmail_id=?2 WHERE id=?1", params![id, remote])?;
        }
        Self::remove_gmail_labels(&tx, account, remote, folders)?;
        tx.commit()?;
        Ok(inserted)
    }

    /// Graph 每封邮件只属于一个文件夹；移动时保留本地行，避免丢失正文缓存和阅读状态。
    pub fn save_graph_message(&self, remote: &str, mut msg: NewMessage) -> Result<Vec<i64>, StoreError> {
        if remote.is_empty() || msg.folder_id <= 0 {
            return Err(StoreError::InvalidData("缺少邮件编号或文件夹".into()));
        }
        let tx = self.conn().unchecked_transaction()?;
        let account = msg.account_id;
        let folder = msg.folder_id;
        let header = msg.message_id_header.trim().trim_matches(['<', '>']).to_string();
        let bracketed = format!("<{header}>");
        let known: Option<i64> = tx
            .query_row(
                "SELECT id FROM message WHERE account_id=?1 AND folder_id=?2 AND gmail_id=?3",
                params![account, folder, remote],
                |row| row.get(0),
            )
            .optional()?;
        let mut inserted = Vec::new();
        let mut old_folder = None;
        let id = if let Some(id) = known {
            id
        } else {
            let existing: Option<(i64, i64)> = tx
                .query_row(
                    "SELECT id,folder_id FROM message WHERE account_id=?1 AND gmail_id=?2 ORDER BY id LIMIT 1",
                    params![account, remote],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some((id, previous_folder)) = existing {
                if previous_folder != folder {
                    let uid: i64 = tx.query_row(
                        "SELECT COALESCE(MAX(uid),0)+1 FROM message WHERE folder_id=?1",
                        [folder],
                        |row| row.get(0),
                    )?;
                    tx.execute(
                        "UPDATE message SET folder_id=?2,uid=?3 WHERE id=?1",
                        params![id, folder, uid],
                    )?;
                    old_folder = Some(previous_folder);
                }
                id
            } else {
                let old: Option<i64> = if header.is_empty() {
                    None
                } else {
                    tx.query_row(
                        "SELECT MIN(id) FROM message WHERE account_id=?1 AND folder_id=?2
                         AND gmail_id IS NULL AND message_id_header IN (?3,?4)
                         AND unixepoch(date_utc)=unixepoch(?5) HAVING COUNT(*)=1",
                        params![account, folder, header, bracketed, msg.date_utc],
                        |row| row.get(0),
                    )
                    .optional()?
                };
                match old {
                    Some(id) => id,
                    None => {
                        msg.uid = tx.query_row(
                            "SELECT COALESCE(MAX(uid),0)+1 FROM message WHERE folder_id=?1",
                            [folder],
                            |row| row.get(0),
                        )?;
                        let ids = Self::insert_rows(&tx, std::slice::from_ref(&msg))?;
                        let id = *ids
                            .first()
                            .ok_or_else(|| StoreError::InvalidData("邮件编号冲突".into()))?;
                        inserted.push(id);
                        id
                    }
                }
            }
        };
        tx.execute(
            "UPDATE message SET
                gmail_id=?2, thread_key=?3, message_id_header=?4, subject=?5,
                from_addr=?6, from_name=?7, to_json=?8, cc_json=?9, date_utc=?10,
                size=?11, is_read=?12,
                is_flagged=CASE WHEN flag_pending=0 THEN ?13 ELSE is_flagged END,
                is_answered=?14, is_draft=?15, has_attachments=?16
             WHERE id=?1",
            params![
                id,
                remote,
                msg.thread_key,
                msg.message_id_header,
                msg.subject,
                msg.from_addr,
                msg.from_name,
                msg.to_json,
                msg.cc_json,
                msg.date_utc,
                i64::from(msg.size),
                i64::from(msg.is_read),
                i64::from(msg.is_flagged),
                i64::from(msg.is_answered),
                i64::from(msg.is_draft),
                i64::from(msg.has_attachments),
            ],
        )?;
        Self::remove_gmail_labels(&tx, account, remote, &[folder])?;
        tx.execute(
            "UPDATE folder SET unread_count=(SELECT COUNT(*) FROM message WHERE folder_id=?1 AND is_read=0) WHERE id=?1",
            [folder],
        )?;
        if let Some(previous_folder) = old_folder {
            tx.execute(
                "UPDATE folder SET unread_count=(SELECT COUNT(*) FROM message WHERE folder_id=?1 AND is_read=0) WHERE id=?1",
                [previous_folder],
            )?;
        }
        tx.commit()?;
        Ok(inserted)
    }

    fn remove_gmail_labels(
        tx: &rusqlite::Transaction<'_>,
        account: i64,
        remote: &str,
        keep: &[i64],
    ) -> Result<(), StoreError> {
        let mut stmt = tx.prepare("SELECT folder_id FROM message WHERE account_id=?1 AND gmail_id=?2")?;
        let folders = stmt
            .query_map(params![account, remote], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for folder in folders {
            if !keep.contains(&folder) {
                tx.execute(
                    "DELETE FROM message WHERE account_id=?1 AND gmail_id=?2 AND folder_id=?3",
                    params![account, remote, folder],
                )?;
                tx.execute("UPDATE folder SET unread_count=(SELECT COUNT(*) FROM message WHERE folder_id=?1 AND is_read=0) WHERE id=?1",[folder])?;
            }
        }
        Ok(())
    }

    pub fn remove_gmail_message(&self, account: i64, remote: &str) -> Result<(), StoreError> {
        let tx = self.conn().unchecked_transaction()?;
        Self::remove_gmail_labels(&tx, account, remote, &[])?;
        tx.commit()?;
        Ok(())
    }

    pub fn confirm_gmail_star(&self, local: i64, flagged: bool) -> Result<(), StoreError> {
        self.conn().execute(
            "UPDATE message SET flag_pending=0 WHERE id=?1 AND is_flagged=?2",
            params![local, flagged],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mail_domain::{AccountDraft, AccountProxyMode, AuthType, MicrosoftMailPath, Security, ServerConfig};

    fn message(account_id: i64, folder_id: i64) -> NewMessage {
        NewMessage {
            account_id,
            folder_id,
            uid: 0,
            thread_key: "thread".into(),
            message_id_header: "<id@example.com>".into(),
            subject: "subject".into(),
            from_name: "sender".into(),
            from_addr: "sender@example.com".into(),
            to_json: "[]".into(),
            cc_json: "[]".into(),
            date_utc: "2026-01-01T00:00:00Z".into(),
            size: 12,
            has_attachments: false,
            is_read: false,
            is_flagged: false,
            is_answered: false,
            is_draft: false,
        }
    }

    #[test]
    fn Graph移动邮件保留本地编号并更新文件夹() {
        let mut store = Store::open_in_memory().unwrap();
        store.run_migrations().unwrap();
        let draft = AccountDraft {
            display_name: "Graph".into(),
            email: "graph@example.com".into(),
            auth_type: AuthType::OAuth2,
            username: "graph@example.com".into(),
            imap: ServerConfig {
                host: "outlook.office365.com".into(),
                port: 993,
                security: Security::Tls,
            },
            smtp: ServerConfig {
                host: "smtp.office365.com".into(),
                port: 587,
                security: Security::StartTls,
            },
            proxy: AccountProxyMode::InheritGlobal,
            color: String::new(),
            enabled: true,
            oauth_provider: Some(mail_domain::OAuthProvider::Microsoft),
            oauth_client_id: "client".into(),
            microsoft_mail_path: MicrosoftMailPath::Graph,
        };
        let account = store.insert_account(&draft, None).unwrap().0;
        let inbox = store
            .upsert_folder_mapped(account, "Inbox", "remote-inbox", "/", mail_domain::FolderKind::Inbox)
            .unwrap();
        let deleted = store
            .upsert_folder_mapped(account, "Deleted Items", "remote-deleted", "/", mail_domain::FolderKind::Trash)
            .unwrap();
        let inserted = store.save_graph_message("remote-message", message(account, inbox)).unwrap();
        let local = inserted[0];
        assert!(store
            .save_graph_message("remote-message", message(account, deleted))
            .unwrap()
            .is_empty());
        assert_eq!(
            store.message_location(local).unwrap().unwrap().folder_id,
            deleted
        );
    }
}
