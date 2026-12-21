use super::*;
#[cfg(test)]
fn test_pool(keys: &[&str], qps: f64, burst: u64) -> KeyPool {
    let mut cfg = crate::config::test_defaults();
    cfg.keys = keys.iter().map(|s| s.to_string()).collect();
    cfg.rate_limiter.qps_per_key = qps;
    cfg.rate_limiter.burst = burst;
    cfg.rate_limiter.token_wait_ms = 0;
    cfg.cooldown.base_seconds = 1;
    cfg.cooldown.max_seconds = 2;
    cfg.health_check.interval_seconds = 1;
    cfg.health_check.timeout_seconds = 1;
    KeyPool::new(&cfg)
}

#[cfg(test)]
mod retry_state_machine_tests {
    use super::*;

    fn build_pool(keys: &[&str]) -> KeyPool {
        test_pool(keys, 100.0, 100)
    }

    #[tokio::test]
    async fn mark_failure_below_threshold_keeps_active() {
        let pool = build_pool(&["k1", "k2"]);
        // 阈值 = 3；两次失败绝不能禁用该 key。
        assert!(!pool.mark_failure("k1", 3).await);
        assert!(!pool.mark_failure("k1", 3).await);
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        assert_eq!(handle.state().await, KeyState::Active);
        assert_eq!(handle.fail_count().await, 2);
    }

    #[tokio::test]
    async fn record_failure_and_maybe_disable_halves_weight_floor_one() {
        // P2：合并写锁路径下，weight 不会减穿到 0，且重复 mark_failure（高阈值）
        // 反复减半最终稳定在 1。
        let pool = build_pool(&["k1"]);
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        // 先把权重抬到 8，模拟 acquire 加分路径的累积，便于观察减半。
        handle.add_weight(7).await;
        assert_eq!(handle.weight().await, 8);
        // 5 次失败、阈值 100 → 永不禁用，仅减半：8→4→2→1→1→1。
        for _ in 0..5 {
            let _ = pool.mark_failure("k1", 100).await;
        }
        assert_eq!(
            handle.weight().await,
            1,
            "weight must floor at 1 after repeated halving"
        );
        assert!(matches!(handle.state().await, KeyState::Active));
        assert_eq!(handle.fail_count().await, 5);
    }

    #[tokio::test]
    async fn record_failure_and_maybe_disable_already_disabled_is_idempotent() {
        // 已 Disabled 的 key 再次 mark_failure：计数仍递增，但权重/状态不动，
        // 且返回 true（语义 = “该次仍落在被禁用 key 上”）。
        let pool = build_pool(&["k1", "k2"]);
        for _ in 0..3 {
            pool.mark_failure("k1", 3).await;
        }
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        assert!(matches!(handle.state().await, KeyState::Disabled { .. }));
        assert_eq!(handle.fail_count().await, 3);
        // 再来一次：返回 true、fail_count++、状态不变。
        let again = pool.mark_failure("k1", 3).await;
        assert!(again, "already-disabled key must report true");
        assert_eq!(handle.fail_count().await, 4);
        assert!(matches!(handle.state().await, KeyState::Disabled { .. }));
    }

    #[tokio::test]
    async fn mark_failure_at_threshold_disables_key() {
        let pool = build_pool(&["k1", "k2"]);
        pool.mark_failure("k1", 3).await;
        pool.mark_failure("k1", 3).await;
        assert!(
            pool.mark_failure("k1", 3).await,
            "third failure should disable the key"
        );
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        assert!(matches!(handle.state().await, KeyState::Disabled { .. }));
        // Disabled 的 key 不会再被获取。
        let acquired = pool.acquire().await.expect("another key still active");
        assert_ne!(acquired.key().await, "k1");
    }

    #[tokio::test]
    async fn recover_disabled_reactivates_key() {
        let pool = build_pool(&["k1", "k2"]);
        for _ in 0..3 {
            pool.mark_failure("k1", 3).await;
        }
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        assert!(matches!(handle.state().await, KeyState::Disabled { .. }));
        pool.recover_disabled("k1").await;
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        assert_eq!(handle.state().await, KeyState::Active);
    }

    #[tokio::test]
    async fn get_disabled_keys_lists_only_disabled() {
        let pool = build_pool(&["k1", "k2", "k3"]);
        for _ in 0..3 {
            pool.mark_failure("k1", 3).await;
        }
        for _ in 0..3 {
            pool.mark_failure("k2", 3).await;
        }
        let disabled = pool.get_disabled_keys().await;
        assert_eq!(disabled.len(), 2);
        assert!(disabled.contains(&"k1".to_string()));
        assert!(disabled.contains(&"k2".to_string()));
        assert!(!disabled.contains(&"k3".to_string()));
    }

    #[tokio::test]
    async fn mark_failure_halves_weight_even_below_threshold() {
        // 即便未到禁用阈值，mark_failure 也必须减小该 key 的权重，这样
        // 随后的加权随机 acquire() 在同一个重试序列内不太可能再次选中它。
        let pool = build_pool(&["k1"]);
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        // 默认权重起始为 1 —— 为了让"减半"可见，先把权重提到一个已知更高值。
        handle.add_weight(7).await; // weight = 1 + 7 = 8
        assert_eq!(handle.weight().await, 8);
        let disabled = pool.mark_failure("k1", 100).await; // 阈值很高 → 不会禁用
        assert!(!disabled);
        let w = handle.weight().await;
        assert_eq!(
            w, 4,
            "weight should be halved (8 → 4) after one mark_failure"
        );
        let disabled2 = pool.mark_failure("k1", 100).await;
        assert!(!disabled2);
        let w2 = handle.weight().await;
        assert_eq!(w2, 2, "weight should halve again (4 → 2)");
    }

    #[tokio::test]
    async fn mark_expired_permanently_excludes_key() {
        let pool = build_pool(&["k1", "k2"]);
        assert!(pool.mark_expired("k1").await);
        // 幂等：重复标记返回 false
        assert!(!pool.mark_expired("k1").await);
        // 未知 key 不影响
        assert!(!pool.mark_expired("nope").await);

        // acquire 永不选中 Expired key
        for _ in 0..20 {
            let h = pool.acquire().await.expect("k2 still active");
            assert_eq!(h.key().await, "k2");
        }

        // cool_down 恢复路径对它无效：reactivate_after_cooldown 返回 false
        // 且状态保持 Expired。
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        assert!(!pool.reactivate_after_cooldown(&handle).await);
        assert!(matches!(handle.state().await, KeyState::Expired));

        // 状态计数：1 active + 1 expired
        let (a, c, d, e) = pool.count_states().await;
        assert_eq!((a, c, d, e), (1, 0, 0, 1));

        // snapshot 呈现 "expired"
        let snap = pool.snapshot().await;
        let states: Vec<&str> = snap.iter().map(|v| v["state"].as_str().unwrap()).collect();
        assert!(states.contains(&"expired"));
        assert!(states.contains(&"active"));
    }

    #[tokio::test]
    async fn mark_transient_failure_halves_weight_and_keeps_active() {
        let pool = build_pool(&["k1"]);
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        handle.add_weight(7).await; // weight = 1 + 7 = 8
        assert_eq!(handle.weight().await, 8);
        pool.mark_transient_failure("k1").await;
        assert_eq!(handle.weight().await, 4, "瞬态失败应把权重减半（8 → 4）");
        assert_eq!(
            handle.state().await,
            KeyState::Active,
            "状态应保持 Active（不冷却）"
        );
        assert_eq!(
            handle.fail_count().await,
            0,
            "瞬态失败不应累加 fail_count（不计禁用阈值）"
        );
    }

    #[tokio::test]
    async fn mark_transient_failure_repeated_never_disables_and_saturates_at_min_weight() {
        // 模拟长时段瞬态暴雨：连续 mark_transient_failure 不该把 key 变 Disabled，
        // 也不该让权重下穿到 0（floor 1，保证单 key 池仍能续试）。
        let pool = build_pool(&["k1"]);
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        for _ in 0..40 {
            pool.mark_transient_failure("k1").await;
        }
        assert!(
            matches!(handle.state().await, KeyState::Active),
            "反复瞬态失败不得置 Disabled"
        );
        assert!(
            handle.weight().await >= 1,
            "权重不得下穿 1（保证单 key 池续试）"
        );
        assert_eq!(handle.fail_count().await, 0, "fail_count 仍为 0");
    }

    #[tokio::test]
    async fn mark_transient_failure_no_ops_on_non_active() {
        // 已 Disabled/Cooling 的 key 调用此方法应 no-op，不死减权重/不复活。
        let pool = build_pool(&["k1"]);
        let handle = pool.inner.read().await.get("k1").cloned().unwrap();
        // 先把它置 Disabled（3 次鉴权失败）。
        for _ in 0..3 {
            pool.mark_failure("k1", 3).await;
        }
        let w_before = handle.weight().await;
        pool.mark_transient_failure("k1").await;
        assert_eq!(
            handle.weight().await,
            w_before,
            "Disabled key 上调用瞬态失败为 no-op"
        );
        assert!(matches!(handle.state().await, KeyState::Disabled { .. }));
    }
}

#[cfg(test)]
mod mask_key_tests {
    use super::mask_key;

    #[test]
    fn short_key_returns_masked_placeholder() {
        assert_eq!(mask_key("abc"), "***");
        assert_eq!(mask_key("abcdefg"), "***");
        assert_eq!(mask_key("abcdefgh"), "***");
    }

    #[test]
    fn ascii_key_reveals_first_and_last_four() {
        assert_eq!(mask_key("nvapi-1234567890abcd"), "nvap***abcd");
    }

    #[test]
    fn unicode_key_does_not_panic() {
        // 8 个以上的 Unicode 字符：不应 panic 且应产生某种掩码。
        let key = "ключ-для-теста-12345";
        let masked = mask_key(key);
        assert!(masked.contains("***"), "masked={}", masked);
    }
}

#[cfg(test)]
mod score_selection_tests {
    use super::*;

    fn build_pool_with_keys(keys: &[&str], qps: f64, burst: u64) -> KeyPool {
        test_pool(keys, qps, burst)
    }

    #[tokio::test]
    async fn acquire_returns_some_when_active_key_exists() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 100);
        let h = pool.acquire().await;
        assert!(h.is_some(), "active key must be acquired");
        if let Some(h) = h {
            h.dec_in_flight();
        }
    }

    #[tokio::test]
    async fn acquire_returns_none_when_all_keys_disabled() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 100);
        pool.mark_failure("k1", 1).await; // single failure with threshold 1 → disable
        let h = pool.acquire().await;
        assert!(h.is_none(), "no active key should yield None");
    }

    #[tokio::test]
    async fn acquire_increments_in_flight_and_release_decrements() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 100);
        let handle = pool.acquire().await.expect("key acquired");
        let handle_ref = &handle;
        let pool_ref = &pool;
        let h_inner = pool_ref.inner.read().await.get("k1").cloned().unwrap();
        assert_eq!(h_inner.in_flight(), 1, "acquire must inc in_flight");
        handle_ref.dec_in_flight();
        assert_eq!(h_inner.in_flight(), 0, "dec_in_flight must restore");
    }

    #[tokio::test]
    async fn token_wait_does_not_block_a_new_cooldown() {
        let pool = build_pool_with_keys(&["k1"], 5.0, 1);
        let handle = pool.acquire().await.unwrap();
        assert!(handle.try_consume_token(0).await);
        let mut wait = Box::pin(handle.try_consume_token(1000));
        assert!(futures_util::poll!(&mut wait).is_pending());
        tokio::time::timeout(Duration::from_millis(100), pool.mark_bad("k1", Some(1)))
            .await
            .expect("cooldown must not wait for the bucket");
        assert!(!wait.await);
        handle.dec_in_flight();
    }

    #[tokio::test]
    async fn try_consume_token_succeeds_on_full_bucket() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 10);
        let handle = pool.acquire().await.expect("key acquired");
        // 桶初始即满（burst=10），一次消费必须立刻成功。
        let got = handle.try_consume_token(50).await;
        assert!(got, "token must be consumed from a full bucket");
        handle.dec_in_flight();
    }

    #[tokio::test]
    async fn try_consume_token_succeeds_when_qps_zero_means_no_limit() {
        // M4：qps=0 的语义是**关闭 per-key 限流**（不再偷偷换成 1 QPS）。
        // 一个有限桶（burst=N）即使被抽干后，因为这桶的 refill 率被设成正无穷、
        // 容量被抬到 u32::MAX，几乎"瞬间"补满，故**连续**消费必须永远 Ok。
        let pool = build_pool_with_keys(&["k1"], 0.0, 1);
        let handle = pool.acquire().await.expect("key acquired");
        // 连续抽干 100 次；零超时；应次次成功——证明 qps=0 ≠ 节流。
        for i in 0..100 {
            assert!(
                handle.try_consume_token(0).await,
                "consume #{} must succeed when qps=0 means unlimited",
                i + 1
            );
        }
        handle.dec_in_flight();
    }

    /// 近似可用令牌（`approx_available_tokens`）必须在每次成功消费后立刻下降，
    /// 且不必取 `TokenBucket` 内部那两把 async 锁（一次 relaxed atomic load 即可）。
    /// 这是 P1 给打分热路径开的旁路；此测试锁定其不变式：① 初始 == capacity（`new`
    /// store 了 cap 的 bits）；② 消费两次后严格下降；③ 与精确 `available_tokens()`
    /// 在同一读锁快照下一致（近似值正是每个精确路径在锁内 store 的那个值）。
    /// 用有限 qps（10 QPS）以便桶容量 / 消费可观察地下降；qps=0 现在表示无限、
    /// 桶被构造成正无穷补充，因而无法观察"消费后下降"。
    #[tokio::test]
    async fn approx_tokens_track_consumption_without_async_locks() {
        let pool = build_pool_with_keys(&["k1"], 10.0, 10);
        let handle = pool.acquire().await.expect("key acquired");
        let h_inner = pool.inner.read().await.get("k1").cloned().unwrap();
        // 近似初始 == capacity（new 里 store 了 cap 的 bits）。
        let approx0 = {
            let g = h_inner.inner.read().await;
            g.bucket.approx_available_tokens()
        };
        assert!(
            (approx0 - 10.0).abs() < 1e-9,
            "approx starts at capacity: {}",
            approx0
        );

        // 消费两个令牌（try_consume_token 硬编码消费 1.0；循环两次）。
        assert!(handle.try_consume_token(0).await, "consume 1");
        assert!(handle.try_consume_token(0).await, "consume 2");
        let approx1 = {
            let g = h_inner.inner.read().await;
            g.bucket.approx_available_tokens()
        };
        assert!(
            approx1 < approx0,
            "approx must strictly decrease after consumption: {} -> {}",
            approx0,
            approx1
        );
        // 近似值必须落在合理区间内：消费了 2 个令牌，桶 1/s 补充，耗时 < 0.1s 间
        // 不会补超过 0.1，所以近似应 < 9（充分宽松，只锁单调性 + 数量级）。
        assert!(
            approx1 < 9.0 && approx1 > 6.0,
            "approx should be ~8 after consuming 2 of 10: got {}",
            approx1
        );
        // 精确 `available_tokens()`（会做同步补充 + store 近似）在本次读取后应与
        // 重新 load 的近似一致。
        let h_inner2 = pool.inner.read().await.get("k1").cloned().unwrap();
        let exact = {
            let g = h_inner2.inner.read().await;
            g.bucket.available_tokens().await
        };
        let approx_after_exact = {
            let g = h_inner2.inner.read().await;
            g.bucket.approx_available_tokens()
        };
        assert!(
            (exact - approx_after_exact).abs() < 1e-9,
            "approx must equal last store(newest exact after available_tokens): exact={}, approx={}",
            exact, approx_after_exact
        );
        handle.dec_in_flight();
    }

    /// token 越多的桶打分越高：先抽干 k2，再 `acquire` 应选中 k1。
    ///
    /// 用有限 qps（10/s，burst=10）构桶，这样消费是真正扣 token 的——抽干
    /// k2 后它的 `token_ratio` 严格低于 k1，打分胜负来自真实 token 差，而非
    /// qps=0 无限桶（`{u32::MAX, f64::INFINITY}`）下「cap 与 cap-10」那种
    /// ~1e-9 的浮点尾差。
    #[tokio::test]
    async fn acquire_prefers_key_with_more_tokens() {
        let pool = build_pool_with_keys(&["k1", "k2"], 10.0, 10);
        // 把 k2 抽干到 0，使其 `token_ratio` 严格低于 k1（k1 桶满）。
        let h2 = pool
            .inner
            .read()
            .await
            .get("k2")
            .cloned()
            .expect("k2 exists");
        for _ in 0..10 {
            // 不走 inc_in_flight，直接消费令牌。
            let got = h2.try_consume_token(0).await;
            assert!(got, "drain k2");
        }
        // 现在 k2 桶空、k1 桶满（10 个）。acquire 必须选 k1。
        let h = pool.acquire().await.expect("active key exists");
        let k = h.key().await;
        assert_eq!(
            k, "k1",
            "score-based selection must prefer k1 (fuller bucket)"
        );
        h.dec_in_flight();
    }

    /// `mark_bad` 必须把一个 key 从 Active 切换到 Cooling，使随后的
    /// `acquire()` 跳过它。这与 `process_upstream_attempt` 中实现的 403
    /// "Authorization failed" 冷却路径对应。
    #[tokio::test]
    async fn mark_bad_puts_key_into_cooling() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 10);
        pool.mark_bad("k1", None).await;

        let h = pool.inner.read().await.get("k1").cloned().unwrap();
        let g = h.inner.read().await;
        assert!(
            matches!(g.state, KeyState::Cooling { .. }),
            "mark_bad must put key into Cooling state"
        );
        drop(g);

        // 现在唯一的 key 处于 Cooling，acquire 必须返回 None。
        let acquire = pool.acquire().await;
        assert!(acquire.is_none(), "Cooling key must not be acquireable");
    }

    /// 回归：一个更短的后续 `mark_bad` 不得缩短既有 Cooling key 的
    /// `ready_at`。没有取最大值规则时，第一个长 Retry-After 之后紧接着
    /// 来的第二个并发 429（带短 Retry-After 或 `None` → base）会覆盖掉
    /// 那条长冷却，让上游在仍被限流时提前再次猛打该 key。
    #[tokio::test]
    async fn mark_bad_preserves_longer_existing_cooldown() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 10);
        let earliest = Instant::now() + Duration::from_secs(1200);
        pool.mark_bad("k1", Some(1200)).await;
        let ready_at_1 = {
            let h = pool.inner.read().await.get("k1").cloned().unwrap();
            let g = h.inner.read().await;
            match g.state {
                KeyState::Cooling { ready_at } => ready_at,
                _ => panic!("must be Cooling after first mark_bad"),
            }
        };
        assert!(ready_at_1 >= earliest);
        pool.disable_key("k1").await;
        pool.mark_failure("k1", 1).await;
        pool.recover_disabled("k1").await;
        assert!(pool.acquire().await.is_none());
        // 第二次标记：短冷却（None → base=1s），严格早于第一次设置的值。
        // 不得把 ready_at 提前。
        pool.mark_bad("k1", None).await;
        let ready_at_2 = {
            let h = pool.inner.read().await.get("k1").cloned().unwrap();
            let g = h.inner.read().await;
            match g.state {
                KeyState::Cooling { ready_at } => ready_at,
                _ => panic!("must remain Cooling after second mark_bad"),
            }
        };
        assert_eq!(
            ready_at_2, ready_at_1,
            "second mark_bad with a shorter cooldown must not shorten the existing one"
        );
        pool.mark_bad("k1", Some(u64::MAX)).await;
        assert!(pool.retry_after().await.unwrap() > 1200);
    }

    /// S5 回归：`reactivate_after_cooldown` 必须在写锁内重检 ready_at。`cool_down_task`
    /// 在读锁下快照"expired"后会释放读锁、再取写锁；该窗口里 `mark_bad` 可能
    /// 把 ready_at 推到未来。机械的无条件 reactivate 会把一个仍应冷却的 key 置
    /// Active、清计数，使其在仍应 honoring Retry-After 时被复用。这里手工模拟：
    /// 先让它 expired、拿 handle、再用长 Retry-After 推远 ready_at，然后调用
    /// reactivate 验证它**不**改状态。
    #[tokio::test]
    async fn reactivate_after_cooldown_respects_a_concurrent_reextension() {
        let pool = build_pool_with_keys(&["k1"], 100.0, 10);
        // 让它进入 Cooling 且 ready_at 在过去。
        pool.mark_bad("k1", Some(0)).await;
        // 拿到 handle（模拟 cool_down_task 快照阶段）。
        let h = pool.inner.read().await.get("k1").cloned().unwrap();
        {
            let g = h.inner.read().await;
            assert!(matches!(g.state, KeyState::Cooling { .. }));
        }
        // 模拟获取写锁前上游再次延长冷却。
        pool.mark_bad("k1", Some(10_000)).await;
        {
            let g = h.inner.read().await;
            assert!(
                matches!(g.state, KeyState::Cooling { ready_at } if ready_at > Instant::now() + Duration::from_secs(1)),
                "after re-mark_bad the cooldown must remain active, got {:?}",
                g.state
            );
        }
        // 现在 reactivate 不该把它置 Active——ready_at 还没到。
        let was_disabled = pool.reactivate_after_cooldown(&h).await;
        assert!(
            !was_disabled,
            "must not report was_disabled for Cooling key"
        );
        let g = h.inner.read().await;
        assert!(
            matches!(g.state, KeyState::Cooling { .. }),
            "must remain Cooling (ready_at not yet reached), got {:?}",
            g.state
        );
    }
}

#[cfg(test)]
mod runtime_key_tests {
    use super::*;

    fn pool(keys: &[&str]) -> KeyPool {
        test_pool(keys, 100.0, 100)
    }

    #[tokio::test]
    async fn removing_then_readding_does_not_revive_old_waiters() {
        let key = "nvapi-local-rotated";
        let pool = test_pool(&[key], 0.01, 1);
        let old = pool.acquire().await.unwrap();
        assert!(old.try_consume_token(0).await);
        let mut waiting = Box::pin(old.try_consume_token(30_000));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(pool.remove_key(key).await);
        assert!(pool.add_key(key.to_string()).await);
        assert!(!tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap());
        assert!(!old.try_consume_token(0).await);
        let new = pool.acquire().await.unwrap();
        assert_ne!(new.identity(), old.identity());
        assert!(new.try_consume_token(0).await);
        new.dec_in_flight();
        old.dec_in_flight();
    }

    #[tokio::test]
    async fn add_then_remove_key_changes_pool() {
        let pool = pool(&["k1"]);
        assert!(pool.add_key("k2-new-key".to_string()).await);
        // 重复添加返回 false。
        assert!(!pool.add_key("k2-new-key".to_string()).await);
        // 过短的 key 被拒绝。
        assert!(!pool.add_key("short".to_string()).await);

        let snap = pool.snapshot().await;
        assert_eq!(snap.len(), 2);
        let maskeds: Vec<&str> = snap
            .iter()
            .map(|v| v.get("key").and_then(|x| x.as_str()).unwrap())
            .collect();
        assert!(maskeds.iter().any(|m| m.contains("k2")));

        assert!(pool.remove_key("k2-new-key").await);
        assert!(!pool.remove_key("k2-new-key").await); // 已经不在池里
        assert_eq!(pool.snapshot().await.len(), 1);
    }

    #[tokio::test]
    async fn snapshot_reports_state_and_in_flight() {
        let pool = pool(&["k1", "k2"]);
        let snap = pool.snapshot().await;
        assert_eq!(snap.len(), 2);
        for v in &snap {
            assert_eq!(v.get("state").and_then(|x| x.as_str()), Some("active"));
            assert_eq!(v.get("in_flight").and_then(|x| x.as_u64()), Some(0));
            assert!(v.get("available_tokens").is_some());
        }
    }
}
