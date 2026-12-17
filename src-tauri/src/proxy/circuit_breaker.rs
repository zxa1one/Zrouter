//! 熔断器模块
//!
//! 实现熔断器模式，用于防止向不健康的供应商发送请求

use super::log_codes::cb as log_cb;
use super::types::AppProxyConfig;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// 熔断器状态
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    /// 关闭状态 - 正常工作
    Closed,
    /// 打开状态 - 熔断激活，拒绝请求
    Open,
    /// 半开状态 - 尝试恢复，允许部分请求通过
    HalfOpen,
}

impl std::fmt::Display for CircuitState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CircuitState::Closed => write!(f, "closed"),
            CircuitState::Open => write!(f, "open"),
            CircuitState::HalfOpen => write!(f, "half_open"),
        }
    }
}

/// 熔断器配置
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CircuitBreakerConfig {
    /// 失败阈值 - 连续失败多少次后打开熔断器
    pub failure_threshold: u32,
    /// 成功阈值 - 半开状态下成功多少次后关闭熔断器
    pub success_threshold: u32,
    /// 超时时间 - 熔断器打开后多久尝试半开（秒）
    pub timeout_seconds: u64,
    /// 错误率阈值 - 错误率超过此值时打开熔断器 (0.0-1.0)
    pub error_rate_threshold: f64,
    /// 最小请求数 - 计算错误率前的最小请求数
    pub min_requests: u32,
}

impl From<&AppProxyConfig> for CircuitBreakerConfig {
    fn from(config: &AppProxyConfig) -> Self {
        Self {
            failure_threshold: config.circuit_failure_threshold,
            success_threshold: config.circuit_success_threshold,
            timeout_seconds: config.circuit_timeout_seconds as u64,
            error_rate_threshold: config.circuit_error_rate_threshold,
            min_requests: config.circuit_min_requests,
        }
    }
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 4,
            success_threshold: 2,
            timeout_seconds: 60,
            error_rate_threshold: 0.6,
            min_requests: 10,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CircuitSnapshot {
    pub state: CircuitState,
    pub remaining_seconds: u64,
    pub failures: u32,
    pub last_status: Option<u16>,
    pub probing: bool,
}

pub struct CircuitBreaker {
    inner: Mutex<Circuit>,
    label: String,
}

struct Circuit {
    config: CircuitBreakerConfig,
    state: CircuitState,
    opened_at: Option<Instant>,
    generation: u64,
    probe_in_flight: bool,
    trip_failures: u32,
    last_status: Option<u16>,
    consecutive_failures: u32,
    consecutive_successes: u32,
    total_requests: u32,
    failed_requests: u32,
}

impl Circuit {
    fn remaining(&self) -> Duration {
        self.opened_at
            .map(|opened| {
                Duration::from_secs(self.config.timeout_seconds).saturating_sub(opened.elapsed())
            })
            .unwrap_or_default()
    }

    fn transition(&mut self, state: CircuitState) {
        self.state = state;
        self.generation = self.generation.wrapping_add(1);
        self.probe_in_flight = false;
        self.opened_at = (state == CircuitState::Open).then(Instant::now);
        self.consecutive_successes = 0;
        if state != CircuitState::HalfOpen {
            self.consecutive_failures = 0;
        }
        if state == CircuitState::Closed {
            self.trip_failures = 0;
            self.last_status = None;
            self.total_requests = 0;
            self.failed_requests = 0;
        }
    }

    fn advance(&mut self, label: &str) {
        if self.state == CircuitState::Open && !self.probe_in_flight && self.remaining().is_zero() {
            self.transition(CircuitState::HalfOpen);
            log::info!(
                "[{}] 熔断器 [{label}] Open → HalfOpen",
                log_cb::OPEN_TO_HALF_OPEN
            );
        }
    }

    fn record(&mut self, success: bool, label: &str) {
        if self.config.failure_threshold == 0 || self.state == CircuitState::Open {
            return;
        }
        self.total_requests = self.total_requests.saturating_add(1);
        if success {
            self.consecutive_failures = 0;
            if self.state == CircuitState::HalfOpen {
                self.consecutive_successes = self.consecutive_successes.saturating_add(1);
                if self.consecutive_successes >= self.config.success_threshold {
                    self.transition(CircuitState::Closed);
                    log::info!(
                        "[{}] 熔断器 [{label}] HalfOpen → Closed",
                        log_cb::HALF_OPEN_TO_CLOSED
                    );
                }
            }
            return;
        }

        self.failed_requests = self.failed_requests.saturating_add(1);
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.consecutive_successes = 0;
        let code = if self.state == CircuitState::HalfOpen {
            log_cb::HALF_OPEN_PROBE_FAILED
        } else if self.consecutive_failures >= self.config.failure_threshold {
            log_cb::TRIGGERED_FAILURES
        } else if self.config.min_requests != 0
            && self.total_requests >= self.config.min_requests
            && f64::from(self.failed_requests) / f64::from(self.total_requests)
                >= self.config.error_rate_threshold
        {
            log_cb::TRIGGERED_ERROR_RATE
        } else {
            return;
        };
        if self.state == CircuitState::Closed {
            self.trip_failures = self.consecutive_failures;
        }
        self.transition(CircuitState::Open);
        log::warn!("[{code}] 熔断器 [{label}] → Open");
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AllowResult {
    pub allowed: bool,
    pub used_half_open_permit: bool,
    generation: u64,
}

/// Holds the attempt's circuit generation. Only this generation can settle its
/// result or release its half-open slot, including after cancellation.
pub(crate) struct CircuitAttempt {
    breaker: Arc<CircuitBreaker>,
    generation: u64,
    probe: bool,
}

impl CircuitAttempt {
    pub(crate) fn new(breaker: Arc<CircuitBreaker>, allowed: AllowResult) -> Self {
        Self {
            breaker,
            generation: allowed.generation,
            probe: allowed.used_half_open_permit,
        }
    }

    pub(crate) fn belongs_to(&self, breaker: &Arc<CircuitBreaker>) -> bool {
        Arc::ptr_eq(&self.breaker, breaker)
    }

    pub(crate) fn record(&self, success: bool, status: Option<u16>) -> bool {
        let mut circuit = self.breaker.inner.lock().unwrap();
        if circuit.generation != self.generation {
            return false;
        }
        if self.probe && circuit.state == CircuitState::Open {
            if success {
                circuit.transition(CircuitState::Closed);
            }
        } else {
            if !self.probe {
                circuit.last_status = status;
            }
            circuit.record(success, &self.breaker.label);
        }
        true
    }
}

impl Drop for CircuitAttempt {
    fn drop(&mut self) {
        if self.probe {
            let mut circuit = self.breaker.inner.lock().unwrap();
            if circuit.generation == self.generation {
                circuit.probe_in_flight = false;
            }
        }
    }
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        Self {
            inner: Mutex::new(Circuit {
                config,
                state: CircuitState::Closed,
                opened_at: None,
                generation: 0,
                probe_in_flight: false,
                trip_failures: 0,
                last_status: None,
                consecutive_failures: 0,
                consecutive_successes: 0,
                total_requests: 0,
                failed_requests: 0,
            }),
            label: String::new(),
        }
    }

    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = label.into();
        self
    }

    pub async fn update_config(&self, config: CircuitBreakerConfig) {
        let mut circuit = self.inner.lock().unwrap();
        if config.failure_threshold == 0 || circuit.config.failure_threshold == 0 {
            circuit.transition(CircuitState::Closed);
        }
        circuit.config = config;
    }

    pub fn snapshot(&self) -> CircuitSnapshot {
        let mut circuit = self.inner.lock().unwrap();
        circuit.advance(&self.label);
        CircuitSnapshot {
            state: circuit.state,
            failures: circuit.trip_failures,
            last_status: circuit.last_status,
            probing: circuit.probe_in_flight,
            remaining_seconds: circuit.remaining().as_millis().div_ceil(1000) as u64,
        }
    }

    // Reserve one health check without admitting normal traffic or restarting the cooldown.
    pub(crate) fn cooldown_probe(self: &Arc<Self>) -> Option<CircuitAttempt> {
        let mut c = self.inner.lock().unwrap();
        if c.state != CircuitState::Open || c.probe_in_flight {
            return None;
        }
        c.probe_in_flight = true;
        Some(CircuitAttempt {
            breaker: self.clone(),
            generation: c.generation,
            probe: true,
        })
    }

    pub async fn allow_request(&self) -> AllowResult {
        let mut circuit = self.inner.lock().unwrap();
        circuit.advance(&self.label);
        let probe = circuit.state == CircuitState::HalfOpen && !circuit.probe_in_flight;
        if probe {
            circuit.probe_in_flight = true;
        }
        AllowResult {
            allowed: circuit.state == CircuitState::Closed || probe,
            used_half_open_permit: probe,
            generation: circuit.generation,
        }
    }

    pub async fn record_success(&self, release_probe: bool) {
        self.record_result(release_probe, true);
    }

    pub async fn record_failure(&self, release_probe: bool) {
        self.record_result(release_probe, false);
    }

    fn record_result(&self, release_probe: bool, success: bool) {
        let mut circuit = self.inner.lock().unwrap();
        if release_probe {
            circuit.probe_in_flight = false;
        }
        circuit.record(success, &self.label);
    }

    pub async fn reset(&self) {
        log::info!(
            "[{}] 熔断器 [{}] → Closed",
            log_cb::MANUAL_RESET,
            self.label
        );
        self.inner.lock().unwrap().transition(CircuitState::Closed);
    }

    #[cfg(test)]
    pub async fn get_state(&self) -> CircuitState {
        self.inner.lock().unwrap().state
    }

    #[cfg(test)]
    pub async fn get_stats(&self) -> CircuitBreakerStats {
        let circuit = self.inner.lock().unwrap();
        CircuitBreakerStats {
            state: circuit.state,
            consecutive_failures: circuit.consecutive_failures,
            consecutive_successes: circuit.consecutive_successes,
            total_requests: circuit.total_requests,
            failed_requests: circuit.failed_requests,
        }
    }

    #[cfg(test)]
    async fn transition_to_open(&self) {
        self.inner.lock().unwrap().transition(CircuitState::Open);
    }

    #[cfg(test)]
    async fn transition_to_half_open(&self) {
        let mut circuit = self.inner.lock().unwrap();
        if circuit.state == CircuitState::Open {
            circuit.transition(CircuitState::HalfOpen);
        }
    }
}

/// 熔断器统计信息
#[cfg(test)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CircuitBreakerStats {
    pub state: CircuitState,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub total_requests: u32,
    pub failed_requests: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_circuit_breaker_closed_to_open() {
        let config = CircuitBreakerConfig {
            failure_threshold: 3,
            ..Default::default()
        };
        let breaker = CircuitBreaker::new(config);

        // 初始状态应该是关闭
        assert_eq!(breaker.get_state().await, CircuitState::Closed);
        assert!(breaker.allow_request().await.allowed);

        // 记录 3 次失败
        for _ in 0..3 {
            breaker.record_failure(false).await;
        }

        // 应该转换到打开状态
        assert_eq!(breaker.get_state().await, CircuitState::Open);
        assert!(!breaker.allow_request().await.allowed);
    }

    #[tokio::test]
    async fn test_circuit_breaker_half_open_to_closed() {
        let config = CircuitBreakerConfig {
            failure_threshold: 2,
            success_threshold: 2,
            ..Default::default()
        };
        let breaker = CircuitBreaker::new(config);

        // 打开熔断器
        breaker.record_failure(false).await;
        breaker.record_failure(false).await;
        assert_eq!(breaker.get_state().await, CircuitState::Open);

        // 手动转换到半开状态
        breaker.transition_to_half_open().await;
        assert_eq!(breaker.get_state().await, CircuitState::HalfOpen);

        // 记录 2 次成功
        breaker.record_success(false).await;
        breaker.record_success(false).await;

        // 应该转换到关闭状态
        assert_eq!(breaker.get_state().await, CircuitState::Closed);
    }

    #[tokio::test]
    async fn test_half_open_transition_does_not_reset_inflight_permit() {
        let config = CircuitBreakerConfig {
            timeout_seconds: 0,
            ..Default::default()
        };
        let breaker = CircuitBreaker::new(config);

        // 进入 Open，然后由于 timeout_seconds=0，allow_request 会立即切换到 HalfOpen 并占用探测名额
        breaker.transition_to_open().await;
        let first = breaker.allow_request().await;
        assert!(first.allowed);
        assert!(first.used_half_open_permit);
        assert_eq!(breaker.get_state().await, CircuitState::HalfOpen);

        // 模拟并发下的“重复 HalfOpen 转换调用”，不应重置 in-flight 计数
        breaker.transition_to_half_open().await;

        // 由于名额仍被占用，第二次请求应被拒绝
        let second = breaker.allow_request().await;
        assert!(!second.allowed);
        assert!(!second.used_half_open_permit);
    }

    #[tokio::test]
    async fn test_circuit_breaker_reset() {
        let config = CircuitBreakerConfig {
            failure_threshold: 2,
            ..Default::default()
        };
        let breaker = CircuitBreaker::new(config);

        // 打开熔断器
        breaker.record_failure(false).await;
        breaker.record_failure(false).await;
        assert_eq!(breaker.get_state().await, CircuitState::Open);

        // 重置
        breaker.reset().await;
        assert_eq!(breaker.get_state().await, CircuitState::Closed);
        assert!(breaker.allow_request().await.allowed);
    }
}
