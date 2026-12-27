//! Sending the prepared request upstream over the pooled reqwest client or
//! the header-case-preserving hyper path, with staged streaming upload accounting.

use super::*;
use crate::proxy::traffic_optimizer::network_guard::{
    classify_reqwest_transport_failure, timed_counting_body, ErrorSource, FailureStage,
    SendTelemetry, UploadCertainty, UploadTiming,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

impl RequestForwarder {
    /// Send one prepared request (compatibility wrapper discarding transport telemetry).
    #[allow(clippy::too_many_arguments, dead_code)]
    pub(super) async fn send_upstream(
        &self,
        url: &str,
        target_for_log: &str,
        method: &http::Method,
        headers: http::HeaderMap,
        extensions: &Extensions,
        body_bytes: Vec<u8>,
        request_is_streaming: bool,
        preserve_exact_header_case: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<ProxyResponse, ProxyError> {
        self.send_upstream_tracked(
            url,
            target_for_log,
            method,
            headers,
            extensions,
            body_bytes,
            request_is_streaming,
            preserve_exact_header_case,
            deadline,
        )
        .await
        .map(|(resp, _)| resp)
        .map_err(|(err, _)| err)
    }

    /// Send one prepared request and return staged transport telemetry (prepared vs
    /// transport-delivered body bytes, upload certainty, failure stage and error source).
    /// Streaming requests bound only the wait for response headers (first-byte timeout);
    /// the body is left to the stream processor's idle timeout.
    #[allow(clippy::too_many_arguments, dead_code)]
    pub(super) async fn send_upstream_tracked(
        &self,
        url: &str,
        target_for_log: &str,
        method: &http::Method,
        headers: http::HeaderMap,
        extensions: &Extensions,
        body_bytes: Vec<u8>,
        request_is_streaming: bool,
        preserve_exact_header_case: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(ProxyResponse, SendTelemetry), (ProxyError, SendTelemetry)> {
        let delivered_counter = Arc::new(AtomicU64::new(0));
        let stale_retry_counter = Arc::new(AtomicU64::new(0));
        self.send_upstream_tracked_with_counters(
            url,
            target_for_log,
            method,
            headers,
            extensions,
            body_bytes,
            request_is_streaming,
            preserve_exact_header_case,
            deadline,
            delivered_counter,
            stale_retry_counter,
        )
        .await
    }

    /// 同 [`send_upstream_tracked`]，但接受外部共享计数器，供客户端取消上传 Drop Guard 与外层超时精确读取已交付字节。
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_upstream_tracked_with_counters(
        &self,
        url: &str,
        target_for_log: &str,
        method: &http::Method,
        headers: http::HeaderMap,
        extensions: &Extensions,
        body_bytes: Vec<u8>,
        request_is_streaming: bool,
        preserve_exact_header_case: bool,
        deadline: Option<tokio::time::Instant>,
        delivered_counter: Arc<AtomicU64>,
        stale_retry_counter: Arc<AtomicU64>,
    ) -> Result<(ProxyResponse, SendTelemetry), (ProxyError, SendTelemetry)> {
        let prepared_len = body_bytes.len() as u64;
        // 确定超时
        let timeout = if self.non_streaming_timeout.is_zero() {
            std::time::Duration::from_secs(600) // 默认 600 秒
        } else {
            self.non_streaming_timeout
        };
        let started = tokio::time::Instant::now();
        if deadline.is_some_and(|at| at <= started) {
            let tel = SendTelemetry {
                prepared_body_bytes: prepared_len,
                delivered_body_bytes: 0,
                stale_retry_body_bytes: 0,
                upload_certainty: UploadCertainty::Confirmed,
                failure_stage: FailureStage::PreSend,
                error_source: ErrorSource::LocalTransport,
                detailed_error_class: "connect_timeout".into(),
                connect_ms: Some(0),
                upload_ms: None,
                ttfb_ms: None,
                is_local_network_error: true,
            };
            return Err((
                ProxyError::Timeout("Copilot Auto request deadline elapsed".into()),
                tel,
            ));
        }
        // 两条传输路径都使用首包超时等待响应头，并受 Copilot Auto 总截止时间约束。
        let effective_deadline = if request_is_streaming {
            let configured = if self.streaming_first_byte_timeout.is_zero() {
                timeout
            } else {
                self.streaming_first_byte_timeout
            };
            let header_deadline = started + configured;
            Some(
                deadline
                    .map(|at| at.min(header_deadline))
                    .unwrap_or(header_deadline),
            )
        } else {
            deadline
        };

        let send_timeout = effective_deadline
            .map(|at| at.saturating_duration_since(started))
            .unwrap_or(timeout);

        // 获取全局代理 URL（上游是本机地址时直连，不送进代理）
        let (upstream_proxy_url, client) = crate::proxy::http_client::upstream_for_url(url);

        // SOCKS5 代理不支持 CONNECT 隧道，需要用 reqwest
        let is_socks_proxy = upstream_proxy_url
            .as_deref()
            .map(|u| u.starts_with("socks5"))
            .unwrap_or(false);

        // 发送请求
        if is_socks_proxy || !preserve_exact_header_case {
            // OpenAI / Copilot / Codex 类后端不依赖原始 header 大小写；走 reqwest
            // 连接池，避免 raw TCP/TLS path 每次请求都重新握手。SOCKS5 也只能走 reqwest。
            log::debug!(
                "[Forwarder] Using pooled reqwest client (preserve_exact_header_case={preserve_exact_header_case}, socks_proxy={is_socks_proxy})"
            );
            let body = bytes::Bytes::from(body_bytes);
            // 最多发送两次。未配置显式代理时客户端按「跟随系统代理」构建，而系统代理只在
            // 构建时解析一次：系统代理在运行期退出或换端口后，全局客户端还往旧端口连、
            // 立刻被拒。连接被拒就换一个按当前系统代理状态新建的候选客户端再试一次，重试
            // 成功才替换全局客户端；重试也被拒说明与系统代理无关，别的上游的连接池不受影响。
            let mut client = client;
            // 重试用的是候选客户端时，记下它新建时看到的全局代际，成功后据此判断能否替换全局客户端
            let mut candidate_generation = None;
            let result = loop {
                let attempt_started = tokio::time::Instant::now();
                let mut request = client.request(method.clone(), url);
                if request_is_streaming {
                    // Only bound waiting for response headers here. Once headers arrive the
                    // stream owns its first-chunk and idle windows; a short total reqwest
                    // timeout would truncate otherwise healthy long completions.
                    request = request.timeout(std::time::Duration::from_secs(24 * 60 * 60));
                } else if deadline.is_some() || !self.non_streaming_timeout.is_zero() {
                    // 有总截止时间时只拿剩余时间，重试不会重新获得完整的 send_timeout
                    let total = deadline.map_or(send_timeout, |at| {
                        at.saturating_duration_since(tokio::time::Instant::now())
                    });
                    request = request.timeout(total);
                }
                for (key, value) in &headers {
                    request = request.header(key, value);
                }
                // 使用 16 KiB 分块流式请求体统计传输层已交付字节，并显式保留 Content-Length
                // 以维持标准定长 HTTP/1.1 请求（避免网关拒绝 Transfer-Encoding: chunked）。
                delivered_counter.store(0, Ordering::Relaxed);
                if !body.is_empty() {
                    request = request.header(http::header::CONTENT_LENGTH, prepared_len.to_string());
                }
                let timing = UploadTiming::default();
                #[cfg(test)]
                let mut post_delivery_test_fault: Option<String> = None;
                #[cfg(test)]
                let counting_body = if let Some((threshold, msg)) =
                    crate::proxy::traffic_optimizer::network_guard::test_fault_injection::take_matching_for_url(url)
                {
                    if threshold >= prepared_len && prepared_len > 0 {
                        post_delivery_test_fault = Some(msg);
                        timed_counting_body(body.clone(), delivered_counter.clone(), timing.clone())
                    } else {
                        crate::proxy::traffic_optimizer::network_guard::test_fault_injection::build_counting_body_with_fault(
                            body.clone(),
                            delivered_counter.clone(),
                            threshold,
                            msg,
                        )
                    }
                } else {
                    timed_counting_body(body.clone(), delivered_counter.clone(), timing.clone())
                };
                #[cfg(not(test))]
                let counting_body = timed_counting_body(body.clone(), delivered_counter.clone(), timing.clone());
                let header_deadline = if request_is_streaming {
                    Some(effective_deadline.expect("streaming requests have a header deadline"))
                } else {
                    None
                };
                let send = request.body(counting_body).send();
                match send_awaiting_headers(send, header_deadline).await {
                    Ok(response) => {
                        let delivered = delivered_counter.load(Ordering::Relaxed).min(prepared_len);
                        let elapsed = attempt_started.elapsed().as_millis() as u64;
                        #[cfg(test)]
                        if let Some(msg) = post_delivery_test_fault.take() {
                            let err = ProxyError::ForwardFailed(format!("上游请求发送失败: {msg}"));
                            let (_, tel) = crate::proxy::traffic_optimizer::network_guard::classify_hyper_transport_failure(
                                &err,
                                prepared_len,
                                delivered,
                                false,
                                elapsed,
                            );
                            break Err((err, tel));
                        }
                        let mut tel = SendTelemetry::for_http_response(
                            response.status().as_u16(),
                            prepared_len,
                            delivered,
                            elapsed,
                            None,
                            None,
                        );
                        timing.apply(attempt_started.into_std(), &mut tel);
                        break Ok((response, tel));
                    }
                    Err(SendError::FirstByteTimeout) => {
                        let streamed = delivered_counter.load(Ordering::Relaxed).min(prepared_len);
                        let elapsed = attempt_started.elapsed().as_millis() as u64;
                        let (delivered, certainty, stage, class_str, is_local_net) =
                            if prepared_len == 0 {
                                (0, UploadCertainty::Confirmed, FailureStage::ResponseWait, "response_timeout", false)
                            } else if streamed == 0 {
                                (0, UploadCertainty::Confirmed, FailureStage::ConnectTimeout, "connect_timeout", true)
                            } else if streamed < prepared_len {
                                (streamed, UploadCertainty::TransportDelivered, FailureStage::BodyUpload, "upload_interrupted", false)
                            } else {
                                (prepared_len, UploadCertainty::TransportDelivered, FailureStage::ResponseWait, "response_timeout", false)
                            };
                        let tel = SendTelemetry {
                            prepared_body_bytes: prepared_len,
                            delivered_body_bytes: delivered,
                            stale_retry_body_bytes: 0,
                            upload_certainty: certainty,
                            failure_stage: stage,
                            error_source: ErrorSource::LocalTransport,
                            detailed_error_class: class_str.into(),
                            connect_ms: if stage == FailureStage::ConnectTimeout {
                                Some(elapsed)
                            } else {
                                None
                            },
                            upload_ms: if stage == FailureStage::BodyUpload {
                                Some(elapsed)
                            } else {
                                None
                            },
                            ttfb_ms: None,
                            is_local_network_error: is_local_net,
                        };
                        break Err((
                            ProxyError::Timeout(format!(
                                "流式响应首包超时: {}s（上游未返回响应头）",
                                send_timeout.as_secs()
                            )),
                            tel,
                        ));
                    }
                    Err(SendError::Transport(error)) => {
                        // 截止时间已过或已有字节交付就不再静默换客户端重试，保留原始传输错误与计数
                        let deadline_passed =
                            effective_deadline.is_some_and(|at| at <= tokio::time::Instant::now());
                        let zero_delivered = delivered_counter.load(Ordering::Relaxed) == 0;
                        let candidate = if candidate_generation.is_none()
                            && !deadline_passed
                            && zero_delivered
                            && is_stale_system_proxy_refusal(&error, url)
                        {
                            crate::proxy::http_client::system_proxy_candidate()
                        } else {
                            None
                        };
                        match candidate {
                            Some((fresh, seen_generation)) => {
                                client = fresh;
                                candidate_generation = Some(seen_generation);
                            }
                            None => {
                                let streamed =
                                    delivered_counter.load(Ordering::Relaxed).min(prepared_len);
                                let elapsed = attempt_started.elapsed().as_millis() as u64;
                                let (_, tel) = classify_reqwest_transport_failure(
                                    &error,
                                    prepared_len,
                                    streamed,
                                    elapsed,
                                );
                                break Err((map_reqwest_send_error(error), tel));
                            }
                        }
                    }
                }
            };
            let (response, tel) = result?;
            if let Some(seen_generation) = candidate_generation {
                crate::proxy::http_client::adopt_system_proxy_candidate(client, seen_generation);
            }
            Ok((ProxyResponse::Reqwest(response), tel))
        } else {
            // HTTP 代理或直连：走 hyper raw write（保持 header 大小写）
            // 如果有 HTTP 代理，hyper_client 会用 CONNECT 隧道穿过代理
            let uri: http::Uri = url.parse().map_err(|e| {
                let err = ProxyError::ForwardFailed(format!(
                    "Invalid upstream URL ({target_for_log}): {e}"
                ));
                let tel = SendTelemetry {
                    prepared_body_bytes: prepared_len,
                    delivered_body_bytes: 0,
                    stale_retry_body_bytes: 0,
                    upload_certainty: UploadCertainty::Confirmed,
                    failure_stage: FailureStage::PreSend,
                    error_source: ErrorSource::LocalTransport,
                    detailed_error_class: "tcp_connect_failed".into(),
                    connect_ms: Some(0),
                    upload_ms: None,
                    ttfb_ms: None,
                    is_local_network_error: true,
                };
                (err, tel)
            })?;
            let pre_send_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let send = crate::proxy::hyper_client::send_request_tracked_with_counters(
                uri,
                target_for_log,
                method.clone(),
                headers,
                extensions.clone(),
                body_bytes,
                send_timeout,
                upstream_proxy_url.as_deref(),
                delivered_counter.clone(),
                stale_retry_counter.clone(),
                pre_send_flag.clone(),
            );
            if let Some(deadline) = effective_deadline {
                match tokio::time::timeout_at(deadline, send).await {
                    Ok(res) => res,
                    Err(_) => {
                        let streamed = delivered_counter.load(Ordering::Relaxed).min(prepared_len);
                        let stale = stale_retry_counter.load(Ordering::Relaxed);
                        let pre_send = pre_send_flag.load(Ordering::Relaxed);
                        let elapsed = started.elapsed().as_millis() as u64;
                        let (delivered, certainty, stage, class_str, is_local_net) =
                            if prepared_len == 0 {
                                (0, UploadCertainty::Confirmed, FailureStage::ResponseWait, "response_timeout", false)
                            } else if streamed == 0 {
                                if pre_send {
                                    (0, UploadCertainty::Confirmed, FailureStage::ConnectTimeout, "connect_timeout", true)
                                } else {
                                    (0, UploadCertainty::Confirmed, FailureStage::PreSend, "upload_interrupted", false)
                                }
                            } else if streamed < prepared_len {
                                (streamed, UploadCertainty::TransportDelivered, FailureStage::BodyUpload, "upload_interrupted", false)
                            } else {
                                (prepared_len, UploadCertainty::TransportDelivered, FailureStage::ResponseWait, "response_timeout", false)
                            };
                        let tel = SendTelemetry {
                            prepared_body_bytes: prepared_len,
                            delivered_body_bytes: delivered,
                            stale_retry_body_bytes: stale,
                            upload_certainty: certainty,
                            failure_stage: stage,
                            error_source: ErrorSource::LocalTransport,
                            detailed_error_class: class_str.into(),
                            connect_ms: if stage == FailureStage::ConnectTimeout {
                                Some(elapsed)
                            } else {
                                None
                            },
                            upload_ms: if stage == FailureStage::BodyUpload {
                                Some(elapsed)
                            } else {
                                None
                            },
                            ttfb_ms: None,
                            is_local_network_error: is_local_net,
                        };
                        Err((
                            ProxyError::Timeout("Upstream response header deadline elapsed".into()),
                            tel,
                        ))
                    }
                }
            } else {
                send.await
            }
        }
    }
}

/// pooled reqwest 路径一次发送没拿到响应头
enum SendError {
    /// 流式请求在首包截止时间内没等到响应头
    FirstByteTimeout,
    /// 传输失败。保留 reqwest 原始错误，调用方据此判断要不要换客户端重试
    Transport(reqwest::Error),
}

/// 发送请求，只等响应头；响应体交给 response_processor 的首包/静默期超时控制
async fn send_awaiting_headers(
    send: impl std::future::Future<Output = Result<reqwest::Response, reqwest::Error>>,
    header_deadline: Option<tokio::time::Instant>,
) -> Result<reqwest::Response, SendError> {
    let response = match header_deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, send)
            .await
            .map_err(|_| SendError::FirstByteTimeout)?,
        None => send.await,
    };
    response.map_err(SendError::Transport)
}

/// 连接失败是否值得换一个按当前系统代理状态新建的客户端重试
///
/// 系统代理在运行期退出或换端口后，按旧状态构建的客户端往旧端口建连接，会立刻被拒。
/// 其余连不上的原因（超时、DNS、TLS、被防火墙拦截）换个客户端也一样，重试只会把
/// failover 前的等待拖长。本机上游走的是直连客户端，与系统代理无关。
pub(super) fn is_stale_system_proxy_refusal(error: &reqwest::Error, url: &str) -> bool {
    use crate::proxy::error::{classify_reqwest_error, NetworkErrorKind};

    classify_reqwest_error(error) == NetworkErrorKind::Refused
        && !crate::proxy::http_client::is_loopback_url(url)
}
