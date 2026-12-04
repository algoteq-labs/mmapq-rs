fn main() {
    let c_src = "c/src";
    let c_inc = "c/include";

    // Glob over the mirrored C sources so a new .c file is picked up
    // automatically instead of silently dropping out of the build (which
    // surfaces only as an undefined symbol in a downstream crate). Sorted
    // for deterministic link order. `cargo:rerun-if-changed=c/src` below
    // re-triggers on any addition.
    let mut entries: Vec<_> = std::fs::read_dir(c_src)
        .expect("c/src mirror directory must exist")
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().map(|x| x == "c").unwrap_or(false))
        .collect();
    entries.sort_by_key(|e| e.file_name());
    let paths: Vec<String> = entries
        .iter()
        .map(|e| e.path().to_str().expect("non-UTF-8 path").to_string())
        .collect();
    let refs: Vec<&str> = paths.iter().map(|s| s.as_str()).collect();

    let c_inc_src = "c/src";
    // The appender-ID administration module (mmapq::admin). It links no
    // queue code; it takes only the pool layout constants from
    // c/src/internal/appender_id_pool.h at compile time.
    let ids_src = "c/tools/mmapq-ids/src/mmapq_appender_id_admin.c";
    let ids_inc = "c/tools/mmapq-ids/include";
    let mut build = cc::Build::new();
    build
        .files(&refs)
        .file(ids_src)
        .include(c_inc)
        .include(c_inc_src)
        .include(ids_inc)
        .define("_GNU_SOURCE", None)
        // The C library's own builds pass this (CMakeLists.txt, Makefile):
        // state machine ops take ctx they don't always use.
        .flag_if_supported("-Wno-unused-parameter")
        .warnings_into_errors(false);

    if std::env::var("PROFILE").unwrap_or_default() == "release" {
        build.define("NDEBUG", None);
    }

    build.compile("mmap_queue");

    println!("cargo:rerun-if-changed=c/src");
    println!("cargo:rerun-if-changed=c/include");
    println!("cargo:rerun-if-changed={ids_src}");
    println!("cargo:rerun-if-changed={ids_inc}");
    println!("cargo:rerun-if-env-changed=PROFILE");
}
