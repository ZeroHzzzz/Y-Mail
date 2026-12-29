//! Microsoft Graph 邮件请求固定发送到微软官方域名，只走 HTTPS 443。
use std::time::Duration;

use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Bytes, client::conn::http1, header, Request, StatusCode};
use hyper_util::rt::TokioIo;
use mail_domain::{Account, AuthType, ConnectionError as Error, MicrosoftMailPath, OAuthProvider, ProxyRoute, Secret};
use serde_json::Value;

const HOST: &str = "graph.microsoft.com";
const ROOT: &str = "/v1.0";
const NORMAL_LIMIT: usize = 8 * 1024 * 1024;
const RAW_LIMIT: usize = 70 * 1024 * 1024;

pub(crate) fn enabled(account: &Account) -> bool {
    account.auth_type == AuthType::OAuth2
        && account.oauth_provider == Some(OAuthProvider::Microsoft)
        && account.microsoft_mail_path == MicrosoftMailPath::Graph
}

fn interrupted(_: impl std::fmt::Debug) -> Error {
    Error::network("微软 Graph 连接中断，请重试")
}

fn malformed() -> Error {
    Error::protocol("微软 Graph 返回的数据格式无效")
}

fn response_error(status: StatusCode, data: &[u8]) -> Error {
    let body: Value = serde_json::from_slice(data).unwrap_or(Value::Null);
    let code = body["error"]["code"].as_str().unwrap_or_default();
    match status.as_u16() {
        401 => Error::auth("微软授权已失效，请重新授权"),
        403 => Error::rejected("微软拒绝了 Graph 请求，请检查邮件权限是否已同意"),
        404 => Error::rejected("微软邮箱中找不到这项内容"),
        410 if code.eq_ignore_ascii_case("syncStateNotFound") => {
            Error::rejected("微软 Graph 变更记录已过期")
        }
        408 | 429 | 500..=599 => Error::network("微软 Graph 服务暂时不可用，请稍后重试"),
        _ => Error::rejected(format!("微软 Graph 请求未成功（{}）", status.as_u16())),
    }
}

pub(crate) struct Graph {
    secret: Secret,
    route: Option<ProxyRoute>,
    sender: Option<http1::SendRequest<Full<Bytes>>>,
    #[cfg(test)]
    script: Option<std::collections::VecDeque<(&'static str, u16, Vec<u8>)>>,
}

impl Graph {
    pub(crate) fn new(secret: Secret, route: Option<ProxyRoute>) -> Self {
        Self {
            secret,
            route,
            sender: None,
            #[cfg(test)]
            script: None,
        }
    }

    #[cfg(test)]
    fn scripted(responses: Vec<(&'static str, u16, &'static [u8])>) -> Self {
        let mut graph = Self::new(Secret::new(String::new()), None);
        graph.script = Some(
            responses
                .into_iter()
                .map(|(path, status, body)| (path, status, body.to_vec()))
                .collect(),
        );
        graph
    }

    async fn send(
        &mut self,
        method: &str,
        path: &str,
        body: Vec<u8>,
        content_type: &str,
        limit: usize,
    ) -> Result<(StatusCode, Bytes), Error> {
        #[cfg(test)]
        if let Some(script) = self.script.as_mut() {
            let (prefix, status, data) = script.pop_front().expect("请求超出测试脚本");
            assert!(format!("{method} {path}").starts_with(prefix));
            return Ok((StatusCode::from_u16(status).unwrap(), Bytes::from(data)));
        }

        let reuse = match self.sender.as_mut() {
            Some(sender) => sender.ready().await.is_ok(),
            None => false,
        };
        if !reuse {
            let tcp =
                mail_net::connect_tcp(HOST, 443, self.route.as_ref(), mail_net::DEFAULT_TIMEOUT).await?;
            let tls = mail_net::tls_wrap(tcp, HOST).await?;
            let (sender, connection) = http1::handshake(TokioIo::new(tls)).await.map_err(interrupted)?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            self.sender = Some(sender);
        }

        let mut auth = header::HeaderValue::from_str(&format!("Bearer {}", self.secret.expose()))
            .map_err(|_| Error::auth("微软授权格式无效"))?;
        auth.set_sensitive(true);
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, HOST)
            .header(header::AUTHORIZATION, auth)
            .header(header::CONTENT_TYPE, content_type)
            .header("Prefer", r#"IdType="ImmutableId""#)
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| malformed())?;
        let response = self
            .sender
            .as_mut()
            .ok_or_else(malformed)?
            .send_request(request)
            .await
            .map_err(interrupted)?;
        let status = response.status();
        let bytes = Limited::new(response.into_body(), limit)
            .collect()
            .await
            .map_err(|_| Error::network("微软 Graph 响应中断或超出大小限制"))?
            .to_bytes();
        Ok((status, bytes))
    }

    async fn request(
        &mut self,
        method: &str,
        path: &str,
        body: Option<Value>,
        optional: bool,
    ) -> Result<Option<Value>, Error> {
        let raw = path.ends_with("/$value");
        let sending = path == "/v1.0/me/sendMail";
        let limit = if raw { RAW_LIMIT } else { NORMAL_LIMIT };
        let data = body.map(|value| value.to_string().into_bytes()).unwrap_or_default();
        let content_type = if sending { "text/plain" } else { "application/json" };
        let result = tokio::time::timeout(
            Duration::from_secs(if raw || sending { 120 } else { 30 }),
            self.send(method, path, data, content_type, limit),
        )
        .await
        .map_err(|_| Error::timeout("微软 Graph 请求超时"))??;
        let (status, bytes) = result;
        if status == StatusCode::NOT_FOUND && optional {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(response_error(status, &bytes));
        }
        if bytes.is_empty() || status == StatusCode::NO_CONTENT || status == StatusCode::ACCEPTED {
            return Ok(Some(Value::Null));
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|_| malformed())
    }

    pub(crate) async fn get(&mut self, path: &str) -> Result<Value, Error> {
        self.request("GET", path, None, false)
            .await?
            .ok_or_else(malformed)
    }

    pub(crate) async fn optional(&mut self, path: &str) -> Result<Option<Value>, Error> {
        self.request("GET", path, None, true).await
    }

    pub(crate) async fn verify(&mut self, email: &str) -> Result<usize, Error> {
        let profile = self.get("/v1.0/me?$select=mail,userPrincipalName").await?;
        let matches = ["mail", "userPrincipalName"].iter().any(|field| {
            profile[*field]
                .as_str()
                .is_some_and(|value| value.eq_ignore_ascii_case(email.trim()))
        });
        if !matches {
            return Err(Error::auth(
                "授权的微软邮箱与当前账号不一致，请选择对应账号重新授权",
            ));
        }
        let mut path = Some("/v1.0/me/mailFolders?$top=100&$select=id".to_string());
        let mut count = 0;
        while let Some(next) = path.take() {
            let folders = self.get(&next).await?;
            count += folders["value"].as_array().ok_or_else(malformed)?.len();
            path = folders["@odata.nextLink"]
                .as_str()
                .map(next_path)
                .transpose()?;
        }
        Ok(count)
    }

    pub(crate) async fn raw(&mut self, id: &str) -> Result<Vec<u8>, Error> {
        let path = format!("/v1.0/me/messages/{}/$value", segment(id));
        let (status, bytes) = tokio::time::timeout(
            Duration::from_secs(120),
            self.send("GET", &path, Vec::new(), "application/json", RAW_LIMIT),
        )
        .await
        .map_err(|_| Error::timeout("微软 Graph 下载邮件正文超时"))??;
        if !status.is_success() {
            return Err(response_error(status, &bytes));
        }
        Ok(bytes.to_vec())
    }

    /// 仅在服务端确认接受后返回成功；网络结果不明时绝不自动重发。
    pub(crate) async fn submit(&mut self, raw: &[u8]) -> Result<(), String> {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let encoded = STANDARD.encode(raw);
        let result = tokio::time::timeout(
            Duration::from_secs(120),
            self.send(
                "POST",
                "/v1.0/me/sendMail",
                encoded.into_bytes(),
                "text/plain",
                NORMAL_LIMIT,
            ),
        )
        .await;
        match result {
            Ok(Ok((StatusCode::ACCEPTED, _))) => Ok(()),
            Ok(Ok((status, body))) if !status.is_success() => {
                let error = response_error(status, &body);
                Err(error.message.replace("请求", "发信请求"))
            }
            _ => Err("微软发信结果未确认，请先检查「已发送」，避免重复投递".into()),
        }
    }

    pub(crate) async fn star(&mut self, id: &str, flagged: bool) -> Result<(), Error> {
        let status = if flagged { "flagged" } else { "notFlagged" };
        self.request(
            "PATCH",
            &format!("/v1.0/me/messages/{}", segment(id)),
            Some(serde_json::json!({"flag":{"flagStatus":status}})),
            false,
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete(&mut self, id: &str, permanent: bool) -> Result<(), Error> {
        let id = segment(id);
        if permanent {
            let deleted = self.get("/v1.0/me/mailFolders/deleteditems?$select=id").await?;
            let deleted_id = remote_id(&deleted["id"])?;
            let message = self
                .get(&format!(
                    "/v1.0/me/messages/{id}?$select=id,parentFolderId"
                ))
                .await?;
            if message["parentFolderId"].as_str() != Some(deleted_id) {
                self.request(
                    "POST",
                    &format!("/v1.0/me/messages/{id}/move"),
                    Some(serde_json::json!({"destinationId":deleted_id})),
                    false,
                )
                .await?;
            }
            self.request(
                "DELETE",
                &format!("/v1.0/me/messages/{id}"),
                None,
                false,
            )
            .await?;
        } else {
            self.request(
                "POST",
                &format!("/v1.0/me/messages/{id}/move"),
                Some(serde_json::json!({"destinationId":"deleteditems"})),
                false,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn resolve(&mut self, identity: mail_store::GmailIdentity) -> Result<String, Error> {
        if let Some(id) = identity.remote.filter(|id| valid_id(id)) {
            return Ok(id);
        }
        let key = identity.header.trim().trim_matches(['<', '>']);
        if key.is_empty() || key.len() > 512 || !key.contains('@') || key.chars().any(char::is_control) {
            return Err(uncertain_identity());
        }
        let escaped = key.replace('\'', "''");
        let filter = format!("internetMessageId eq '{escaped}'");
        let path = format!(
            "/v1.0/me/messages?$filter={}&$select=id,internetMessageId,receivedDateTime&$top=2",
            query(&filter)
        );
        let list = self.get(&path).await?;
        let rows = list["value"].as_array().ok_or_else(uncertain_identity)?;
        if rows.len() != 1
            || rows[0]["internetMessageId"]
                .as_str()
                .is_none_or(|value| value.trim_matches(['<', '>']) != key)
            || rows[0]["receivedDateTime"]
                .as_str()
                .and_then(parse_datetime)
                .as_deref()
                != Some(identity.date.as_str())
        {
            return Err(uncertain_identity());
        }
        remote_id(&rows[0]["id"]).map(str::to_owned)
    }
}

pub(crate) fn remote_id(value: &Value) -> Result<&str, Error> {
    value.as_str().filter(|id| valid_id(id)).ok_or_else(malformed)
}

pub(crate) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 2048
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.+/=".contains(&byte))
}

pub(crate) fn segment(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

pub(crate) fn query(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

pub(crate) fn next_path(value: &str) -> Result<String, Error> {
    let url = url::Url::parse(value).map_err(|_| malformed())?;
    if url.scheme() != "https"
        || url.host_str() != Some(HOST)
        || url.port_or_known_default() != Some(443)
        || !url.path().starts_with("/v1.0/")
        || url.username() != ""
        || url.password().is_some()
    {
        return Err(malformed());
    }
    Ok(format!("{}{}", url.path(), url.query().map(|q| format!("?{q}")).unwrap_or_default()))
}

pub(crate) fn delta_expired(error: &Error) -> bool {
    error.message == "微软 Graph 变更记录已过期"
}

pub(crate) fn received(value: &Value) -> Result<String, Error> {
    ["receivedDateTime", "sentDateTime", "createdDateTime"]
        .iter()
        .find_map(|field| value[*field].as_str().and_then(parse_datetime))
        .ok_or_else(malformed)
}

fn parse_datetime(value: &str) -> Option<String> {
    let value = value.strip_suffix('Z')?;
    let date_time = value.split_once('T')?;
    let mut date = date_time.0.split('-');
    let year = date.next()?.parse::<i64>().ok()?;
    let month = date.next()?.parse::<u32>().ok()?;
    let day = date.next()?.parse::<u32>().ok()?;
    if date.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let mut time = date_time.1.split(':');
    let hour = time.next()?.parse::<i64>().ok()?;
    let minute = time.next()?.parse::<i64>().ok()?;
    let second = time.next()?.split('.').next()?.parse::<i64>().ok()?;
    if time.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let days = mail_domain::dates::days_from_civil(year, month, day);
    Some(mail_domain::dates::format_iso8601_utc(
        days * 86_400 + hour * 3600 + minute * 60 + second,
    ))
}

fn uncertain_identity() -> Error {
    Error::rejected("无法唯一匹配旧邮件，请刷新邮箱后重试")
}

pub(crate) fn is_uncertain_identity(error: &Error) -> bool {
    error.message == "无法唯一匹配旧邮件，请刷新邮箱后重试"
}

impl crate::MailEngine {
    pub(crate) async fn graph_for_message(
        &self,
        account_id: i64,
        local: i64,
    ) -> Result<Option<(Graph, String)>, crate::EngineError> {
        let account = self.get_account(mail_domain::AccountId(account_id))?;
        if !enabled(&account) {
            return Ok(None);
        }
        let identity = {
            self.store()
                .gmail_identity(account_id, local)?
                .ok_or(crate::EngineError::MessageNotFound(local))?
        };
        let secret = self.resolved_secret(&account).await?;
        let route = crate::proxies::resolve_route_with(&self.store, self.secrets(), account.proxy)?;
        let mut graph = Graph::new(secret, route);
        graph.verify(&account.email).await?;
        let id = graph.resolve(identity).await?;
        Ok(Some((graph, id)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 邮箱编号与增量链接会校验() {
        assert!(valid_id("AAMkAD+///=="));
        assert!(!valid_id("has space"));
        assert_eq!(segment("../secret"), "..%2Fsecret");
        assert!(next_path("https://graph.microsoft.com/v1.0/me/messages?$skiptoken=x").is_ok());
        assert!(next_path("https://example.com/v1.0/me/messages").is_err());
        assert!(next_path("http://graph.microsoft.com/v1.0/me/messages").is_err());
    }

    #[test]
    fn Graph 日期规范为秒级UTC() {
        assert_eq!(
            parse_datetime("2026-12-29T13:46:44.123Z").as_deref(),
            Some("2026-12-29T13:46:44Z")
        );
        assert!(parse_datetime("not a date").is_none());
    }

    #[test]
    fn 只把旧邮件身份不明当作可暂缓错误() {
        assert!(is_uncertain_identity(&uncertain_identity()));
        assert!(!is_uncertain_identity(&response_error(
            StatusCode::FORBIDDEN,
            b"{}"
        )));
    }

    #[tokio::test]
    async fn 发信只接受202回执且不会自动重试() {
        let mut api = Graph::scripted(vec![("POST /v1.0/me/sendMail", 202, b"")]);
        api.submit(b"Subject: hi\r\n\r\nbody").await.unwrap();

        let mut api = Graph::scripted(vec![("POST /v1.0/me/sendMail", 503, b"")]);
        assert!(api.submit(b"Subject: hi\r\n\r\nbody").await.unwrap_err().contains("结果未确认"));
    }
}
