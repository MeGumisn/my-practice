use crate::limiter::limiter::Limiter;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

pub struct GcraLimiter {
    baseline_time: SystemTime,
    // TAT (Theoretical Arrival Time): 理論到達時間（相對毫秒）
    // 只需要這一個原子變數，不需要任何打包、拆包、位元移位操作！
    tat: AtomicU64,
    emission_interval_ms: u64, // 發射間隔：漏掉 1 單位水所需的毫秒數 (1000 / leak_rate)
    max_delay_ms: u64,         // 最大延遲：(capacity * emission_interval_ms)
}

impl GcraLimiter {
    pub fn new(capacity: u64, leak_rate_per_sec: u64) -> Self {
        let emission_interval_ms = 1000 / leak_rate_per_sec;
        let max_delay_ms = capacity * emission_interval_ms;

        Self {
            baseline_time: SystemTime::now(),
            // 初始狀態設為滿：TAT 直接設為當前時間 + 最大延遲
            tat: AtomicU64::new(max_delay_ms),
            emission_interval_ms,
            max_delay_ms,
        }
    }
}

impl Limiter for GcraLimiter {
    fn process(&self, packet: u64) -> bool {
        let now_ms = SystemTime::now()
            .duration_since(self.baseline_time)
            .unwrap_or_default()
            .as_millis() as u64;

        let mut old_tat = self.tat.load(Ordering::Acquire);

        loop {
            // 1. 計算如果接受這個 packet，理論上 TAT 會被推遲到什麼時候
            let increment = packet * self.emission_interval_ms;
            let base_tat = std::cmp::max(old_tat, now_ms);
            let new_tat = base_tat.saturating_add(increment);

            // 2. 核心判斷：如果新的 TAT 距離當前時間太遠，說明排隊太長（桶滿了），直接拒絕
            if new_tat.saturating_sub(now_ms) > self.max_delay_ms {
                return false;
            }

            // 3. CAS 更新（不涉及复杂的位运算，極快）
            match self.tat.compare_exchange_weak(
                old_tat,
                new_tat,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual_tat) => old_tat = actual_tat,
            }
        }
    }
}
