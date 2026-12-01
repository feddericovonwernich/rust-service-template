#[allow(dead_code)]
pub mod service {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/service.v1.rs"));
    }
}
