use crate::limiter::limiter::Limiter;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

pub struct LimitedBucket {
    // 基準時間點（結構體創建時的時間）
    baseline_time: SystemTime,
    // 打包狀態（64位元）：
    // 高 32 位：相對於 baseline_time 的毫秒數 (relative_millis)
    // 低 32 位：目前水位 (water_level)
    state: AtomicU64,
    capacity: u32,
    leak_rate_per_sec: u32, // 每秒漏水速率
}

impl LimitedBucket {
    pub fn new(capacity: u32, leak_rate: u32) -> Self {
        let now = SystemTime::now();
        // 水位直接設為 capacity。同時預約時間就是當前（0 毫秒）
        let initial_water = capacity;
        let initial_state = (0u64 << 32) | (initial_water as u64);

        Self {
            baseline_time: now,
            state: AtomicU64::new(initial_state),
            capacity,
            leak_rate_per_sec: leak_rate,
        }
    }
}

impl Limiter for LimitedBucket {
    fn process(&self, packet: u64) -> bool {
        // 計算當前時間相對於基準點的毫秒數
        let current_relative_millis = SystemTime::now()
            .duration_since(self.baseline_time)
            .unwrap_or_default()
            .as_millis() as u32;

        let mut old_raw = self.state.load(Ordering::Acquire);

        loop {
            // 1. 解包
            let last_out_time_millis = (old_raw >> 32) as u32;
            let water_level = (old_raw & 0xFFFFFFFF) as u32;

            // 2. 毫秒級精確計算時間差
            let duration_millis = current_relative_millis.saturating_sub(last_out_time_millis);

            // 3. 毫秒級漏水量計算：(速率 * 毫秒) / 1000
            // 使用 u64 避免中間乘法溢出
            let leaked = ((self.leak_rate_per_sec as u64 * duration_millis as u64) / 1000) as u32;

            // 4. 計算漏水後水位與預估水位
            let current_water = water_level.saturating_sub(leaked);
            let estimate_water_level = current_water.saturating_add(packet as u32);

            // 5. 超出容量，直接拒絕（此時看到的 estimate 也是準確的即時預估）
            if estimate_water_level > self.capacity {
                return false;
            }

            // 6. 打包新狀態：高 32 位改存當前的相對毫秒數
            let new_raw = ((current_relative_millis as u64) << 32) | (estimate_water_level as u64);

            // 7. CAS 樂觀鎖嘗試更新
            match self.state.compare_exchange_weak(
                old_raw,
                new_raw,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return true;
                }
                Err(actual_raw) => {
                    // 如果中途有其他執行序搶先成功（更新了時間和水位），
                    // 我們會拿到最新狀態，重新進入 loop 重新計算漏水和水位
                    old_raw = actual_raw;
                }
            }
        }
    }
}
