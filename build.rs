fn main() {
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc is available");
    unsafe { std::env::set_var("PROTOC", protoc) };
    prost_build::compile_protos(&["proto/service/v1/events.proto"], &["proto"])
        .expect("protobuf schema compiles");
    println!("cargo:rerun-if-changed=proto/service/v1/events.proto");
}
