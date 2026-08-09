pub trait Limiter {
    fn process(&self,packet: u64) -> bool;
}
