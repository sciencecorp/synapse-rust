//! Regenerates `src/api` from the `synapse-api` submodule.
//!
//! Run from anywhere with `cargo run -p codegen` (or `scripts/generate.sh`).
//! The protos are compiled with `protox`, so `protoc` is not needed.

use std::fs;
use std::path::{Path, PathBuf};

fn collect_protos(dir: &Path, root: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("reading {}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect_protos(&path, root, out);
        } else if path.extension().is_some_and(|e| e == "proto") {
            out.push(path.strip_prefix(root).unwrap().to_path_buf());
        }
    }
}

fn main() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let proto_root = repo.join("synapse-api");
    let out_dir = repo.join("src/api");

    let mut protos = Vec::new();
    collect_protos(&proto_root.join("api"), &proto_root, &mut protos);
    assert!(
        !protos.is_empty(),
        "no protos under {}; run `git submodule update --init`",
        proto_root.display()
    );

    let descriptors = protox::compile(&protos, [&proto_root]).expect("compiling protos");

    fs::create_dir_all(&out_dir).unwrap();
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .build_transport(false)
        .out_dir(&out_dir)
        .compile_fds(descriptors)
        .expect("generating code");

    let version = fs::read_to_string(proto_root.join("VERSION")).expect("reading VERSION");
    fs::write(
        repo.join("src/api_version.rs"),
        format!(
            "// Generated from synapse-api/VERSION by `cargo run -p codegen`. Do not edit.\n\n\
             /// Version of the Synapse API this crate was generated from.\n\
             pub const SYNAPSE_API_VERSION: &str = \"{}\";\n",
            version.trim()
        ),
    )
    .unwrap();

    println!(
        "generated {} protos into {}",
        protos.len(),
        out_dir.display()
    );
}
