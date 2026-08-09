mod generic_cell_rate_algorithm;
mod limited_bucket;
mod limiter;

#[cfg(test)]
mod tests {
    use crate::limiter::generic_cell_rate_algorithm::GcraLimiter;
    use crate::limiter::limited_bucket::LimitedBucket;
    use crate::limiter::limiter::Limiter;
    use rand::random_range;
    use std::sync::Arc;
    use std::thread;
    use std::thread::sleep;
    use std::time::{Duration, SystemTime};

    fn test_limiter(limiter: Arc<impl Limiter + Send + Sync + 'static>) {
        let limter_arc = Arc::new(limiter);
        let mut thread_vec = Vec::new();
        let mut total_packet = 0;
        let start_time = SystemTime::now();
        for i in 0..5 {
            let bucket = limter_arc.clone();
            let packet = random_range(5u64..60u64);
            total_packet += packet;
            // let sleep_time = random_range(100u64..5000u64);
            let t = thread::spawn(move || {
                // sleep(Duration::from_millis(sleep_time));

                let mut retry_count = 0;
                loop {
                    // 嘗試入桶消費
                    let success = bucket.process(packet);
                    if success {
                        if retry_count > 0 {
                            println!(
                                "【成功】Thread {} 消費成功！(重試了 {} 次), Packet 大小: {}",
                                i, retry_count, packet
                            );
                        } else {
                            println!(
                                "【成功】Thread {} 第一次嘗試就消費成功！Packet 大小: {}",
                                i, packet
                            );
                        }
                        break; // 消費成功，跳出循環，結束線程
                    } else {
                        retry_count += 1;
                        // 被限流拒絕後，稍作等待（退避機制）再重新消費
                        // 這裡選擇睡眠 50 毫秒，你可以根據漏水速率調整
                        sleep(Duration::from_millis(50));
                    }
                }
            });
            thread_vec.push(t);
        }
        thread_vec.into_iter().for_each(|t| t.join().unwrap());
        println!(
            "duration: {:?}, total packet: {}",
            start_time.elapsed(),
            total_packet
        );
    }

    #[test]
    fn test_limited_bucket_process() {
        let bucket_arc = Arc::new(LimitedBucket::new(100, 10));
        test_limiter(bucket_arc);
    }

    #[test]
    fn test_gcra_process() {
        let gcra_arc = Arc::new(GcraLimiter::new(100, 10));
        test_limiter(gcra_arc);
    }
}
