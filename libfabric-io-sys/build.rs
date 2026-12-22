use bindgen::callbacks::{IntKind, ParseCallbacks};
use std::env;
use std::path::PathBuf;

#[derive(Debug)]
struct FabricMacros;

impl ParseCallbacks for FabricMacros {
    fn int_macro(&self, name: &str, _value: i64) -> Option<IntKind> {
        // Bindgen otherwise infers signed -1 for these unsigned sentinels.
        match name {
            "FI_ADDR_UNSPEC" | "FI_ADDR_NOTAVAIL" | "FI_KEY_NOTAVAIL" => Some(IntKind::U64),
            "FI_SHARED_CONTEXT" => Some(IntKind::Custom {
                name: "usize",
                is_signed: false,
            }),
            _ => None,
        }
    }
}

fn main() {
    let fabric = pkg_config::Config::new()
        .statik(false)
        .probe("libfabric")
        .expect("libfabric not found; install pkg-config and libfabric-dev");
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR is unset"));
    let wrapper = out.join("wrapper.c");

    bindgen::Builder::default()
        .header("wrapper.h")
        .clang_args(
            fabric
                .include_paths
                .iter()
                .map(|p| format!("-I{}", p.display())),
        )
        .allowlist_type("fi_.*|fid|fid_.*")
        .allowlist_function("fi_.*")
        .blocklist_function("fi_(rx|tx)_size_left")
        .allowlist_var("FI_.*")
        .clang_macro_fallback()
        .clang_macro_fallback_build_dir(&out)
        .blocklist_type("iovec|pollfd|pthread_mutex_t|pthread_cond_t")
        .raw_line("use libc::{iovec, pollfd, pthread_mutex_t, pthread_cond_t};")
        .prepend_enum_name(false)
        .derive_default(true)
        .derive_debug(false)
        .generate_comments(false)
        .wrap_unsafe_ops(true)
        .wrap_static_fns(true)
        .wrap_static_fns_path(&wrapper)
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
        .parse_callbacks(Box::new(FabricMacros))
        .generate()
        .expect("failed to generate libfabric bindings; install libclang-dev")
        .write_to_file(out.join("bindings.rs"))
        .expect("failed to write libfabric bindings");

    cc::Build::new()
        .include(".")
        .includes(&fabric.include_paths)
        .file(wrapper)
        .compile("fabric_wrapper");
}
