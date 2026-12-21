use super::*;
use tokio::sync::Mutex;
/// 简单的令牌桶实现。不可 Clone —— 克隆会静默重置 `tokens` 和
/// `last_refill`，从而绕过限流。每个 key 在其生命周期内只持有一个桶。
pub struct TokenBucket {
    pub(super) capacity: f64,
    refill_per_sec: f64,
    /// 令牌数与上次补充时间总是一起读改，合并进同一把锁，消费路径锁获取减半。
    state: Mutex<(f64, Instant)>,
    /// 打分热路径用的"近似"可用令牌快照——以 `f64::to_bits()` 存进一个
    /// `AtomicU64`。每次我们在 `tokens` Mutex 锁内观察/改动桶的真实令牌数
    /// 之后，顺手 `store` 一次此值；`approx_available_tokens()` 只做一次
    /// relaxed atomic load、**不取那两把 async 锁**。
    ///
    /// 动机：`acquire_excluding` 在每个上游请求都会对 N 个候选 key 各走一次
    /// `available_tokens()`，后者内部要先取桶的 async 锁（一次 await 调度点）。
    /// 在大池（admin 批量灌上千 key）下，每请求 N×2 把锁 + N 个跨线程 await
    /// 是选择阶段的瓶颈。打分只需要"哪个 key 更满"的粗排，不需要到实时精度，
    /// 因此给打分一条 relaxed-load 旁路。
    ///
    /// 近似值的陈旧性是有界的：它与真实值偏差最多"自上次某条 holder 改动桶
    /// 起累积的 refill"，且恒夹在 `[0, capacity]`；单调反映"谁更满"，对打分
    /// 足矣。`try_consume` / `consume_with_timeout` 仍走精确锁路径并原子地扣，
    /// 限流正确性不依赖此近似值。
    approx_tokens: std::sync::atomic::AtomicU64,
}

/// 非阻塞消费尝试的结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeError {
    /// 当前桶中令牌数少于请求数量。
    NotEnough,
}

pub(super) async fn wait_for_refill(delay: Duration, deadline: Instant) -> bool {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() || delay == Duration::MAX {
        return false;
    }
    tokio::time::sleep(delay.min(remaining)).await;
    true
}

impl TokenBucket {
    fn store_approx(&self, v: f64) {
        // 夹到容量上限——refill 路径在锁内已夹过，但守住并发写下的数值边界，
        // 也避免 NaN 的 bits（NaN 在 load 端会还原成 NaN，破坏排序）。
        let clamped = if v.is_finite() {
            v.min(self.capacity).max(0.0)
        } else {
            self.capacity
        };
        self.approx_tokens
            .store(clamped.to_bits(), std::sync::atomic::Ordering::Relaxed);
    }

    /// 近似可用令牌数——纯 relaxed atomic load，不取任何 async 锁。供打分
    /// 热路径使用。值为"最近一次某条持有者观察桶时所留下的快照"，故可能略微
    /// 滞后于真实 refill 累积值，但恒在 `[0, capacity]`。详细说明见结构体注释。
    pub fn approx_available_tokens(&self) -> f64 {
        let bits = self
            .approx_tokens
            .load(std::sync::atomic::Ordering::Relaxed);
        f64::from_bits(bits)
    }

    pub fn new(capacity: u32, refill_per_sec: f64) -> Self {
        let cap = capacity as f64;
        Self {
            capacity: cap,
            refill_per_sec,
            state: Mutex::new((cap, Instant::now())), // 起始即满
            approx_tokens: std::sync::atomic::AtomicU64::new(cap.to_bits()),
        }
    }

    /// 按经过时间比例补充令牌。调用时必须同时持有两把锁。
    fn refill_locked(&self, toks: &mut f64, last: &mut Instant) {
        let now = Instant::now();
        let elapsed = now.duration_since(*last).as_secs_f64();
        if elapsed > 0.0 && self.refill_per_sec > 0.0 {
            *toks = (*toks + elapsed * self.refill_per_sec).min(self.capacity);
            *last = now;
        }
    }

    /// 当前可用令牌的非阻塞快照（在刷新补充之后）。若补充速率为零（桶保持
    /// 全满）则返回 `capacity`。
    pub async fn available_tokens(&self) -> f64 {
        if self.refill_per_sec <= 0.0 {
            return self.capacity;
        }
        let mut st = self.state.lock().await;
        {
            let (toks, last) = &mut *st;
            self.refill_locked(toks, last);
        }
        self.store_approx(st.0);
        st.0
    }

    /// 尝试**不阻塞**地消费 `tokens` 个令牌。桶中令牌足够时返回 `Ok(())`
    /// （随刷新补充一起原子地扣除令牌）；否则返回 `Err(NotEnough)` —— 调用方
    /// 应当等待或切换到另一个 key。
    pub async fn try_consume(&self, tokens: f64) -> Result<(), ConsumeError> {
        self.consume_or_wait(tokens)
            .await
            .map_err(|_| ConsumeError::NotEnough)
    }

    async fn consume_or_wait(&self, tokens: f64) -> Result<(), Duration> {
        self.consume_checked(tokens, None, None)
            .await
            .map_err(Wait::duration)
    }
    pub(super) async fn consume_checked(
        &self,
        tokens: f64,
        shared: Option<(&std::sync::Mutex<Quotas>, &str)>,
        revoked: Option<&tokio::sync::watch::Sender<bool>>,
    ) -> Result<(), Wait> {
        if tokens <= 0.0 {
            return Ok(());
        }
        let mut st = self.state.lock().await;
        // refill_locked 在 refill_per_sec == 0 时是空操作（内部有判断），
        // 所以一个永久（不补充）的桶在这里就是从初始容量里往下扣 —— 效果与
        // 显式提前返回的 consume() 一样，只是不走那条特判分支。
        {
            let (toks, last) = &mut *st;
            self.refill_locked(toks, last);
        }
        if st.0 >= tokens {
            // 持有读锁至扣费结束，删除方在更新分组绑定前撤销句柄。
            let membership = revoked.map(|signal| signal.borrow());
            if membership.as_deref() == Some(&true) {
                return Err(Wait::Key(Duration::ZERO));
            }
            // 不跨 await，单钥检查、共享桶扣费、单钥扣费作为一次入场。
            if let Some((quotas, key)) = shared {
                quotas.lock().unwrap().charge(key, Instant::now())?;
            }
            st.0 -= tokens;
            self.store_approx(st.0);
            return Ok(());
        }
        self.store_approx(st.0);
        let delay = (tokens - st.0) / self.refill_per_sec;
        Err(Wait::Key(
            Duration::try_from_secs_f64(delay).unwrap_or(Duration::MAX),
        ))
    }

    /// 消费 `tokens` 个令牌，最多等待到 `deadline`。成功返回 `Ok(())`，
    /// 截止时间前仍未攒够令牌则返回 `Err(ConsumeError::NotEnough)`。
    pub async fn consume_with_timeout(
        &self,
        tokens: f64,
        deadline: Instant,
    ) -> Result<(), ConsumeError> {
        while let Err(delay) = self.consume_or_wait(tokens).await {
            if !wait_for_refill(delay, deadline).await {
                return Err(ConsumeError::NotEnough);
            }
        }
        Ok(())
    }

    /// 尝试消费 `tokens` 个令牌，等待直到令牌足够。仅为兼容旧测试而保留；
    /// 生产代码应优先使用 `try_consume` / `consume_with_timeout`，避免无限等待。
    #[deprecated = "使用 try_consume 或 consume_with_timeout 以支持超时换 key"]
    pub async fn consume(&self, tokens: f64) -> Result<(), ConsumeError> {
        if tokens <= 0.0 {
            return Ok(());
        }
        if self.refill_per_sec <= 0.0 {
            // 没配置补充 —— 绝不永久阻塞。桶初始即满且无从补充，直接返回成功。
            return Ok(());
        }
        loop {
            let mut st = self.state.lock().await;
            let now = Instant::now();
            let elapsed = now.duration_since(st.1).as_secs_f64();
            let added = elapsed * self.refill_per_sec;
            if added > 0.0 {
                st.0 = (st.0 + added).min(self.capacity);
                st.1 = now;
                self.store_approx(st.0);
            }
            if st.0 >= tokens {
                st.0 -= tokens;
                self.store_approx(st.0);
                return Ok(());
            }
            // 令牌不足；释放锁，睡到预计凑够的时刻。
            let need = tokens - st.0;
            drop(st);
            let wait_secs = need / self.refill_per_sec;
            if wait_secs > 0.0 {
                tokio::time::sleep(Duration::from_secs_f64(wait_secs)).await;
            }
            // 再循环一次
        }
    }
}

impl std::fmt::Debug for TokenBucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "TokenBucket {{ capacity: {}, refill_per_sec: {} }}",
            self.capacity, self.refill_per_sec
        )
    }
}
