fn main() {
    let zstd = pkg_config::Config::new()
        .statik(true)
        .cargo_metadata(false)
        .atleast_version("1.4.0")
        .probe("libzstd")
        .expect("packaged static libzstd and headers are required");
    cc::Build::new()
        .file("native/resistance_zstd.c")
        .includes(&zstd.include_paths)
        .warnings(true)
        .compile("setups_archive_zstd");
    // Rust's static archive search does not inherit the C linker's multiarch
    // defaults when pkg-config emits only -lzstd. Resolve with the target C
    // compiler, never a hard-coded host path or a dynamic-library fallback.
    let archive = zstd
        .link_paths
        .iter()
        .map(|path| path.join("libzstd.a"))
        .find(|path| path.is_file())
        .unwrap_or_else(|| {
            let output = cc::Build::new()
                .get_compiler()
                .to_command()
                .arg("-print-file-name=libzstd.a")
                .output()
                .expect("resolve packaged static libzstd with target compiler");
            assert!(output.status.success(), "static libzstd discovery failed");
            std::path::PathBuf::from(
                String::from_utf8(output.stdout)
                    .expect("archive path UTF-8")
                    .trim(),
            )
        });
    assert!(
        archive.is_file(),
        "target compiler cannot find packaged libzstd.a"
    );
    println!(
        "cargo:rustc-link-search=native={}",
        archive.parent().expect("archive parent").display()
    );
    for path in zstd.link_paths {
        println!("cargo:rustc-link-search=native={}", path.display());
    }
    for library in zstd.libs {
        if library == "zstd" {
            println!("cargo:rustc-link-lib=static={library}");
        } else {
            println!("cargo:rustc-link-lib={library}");
        }
    }
    println!("cargo:rerun-if-changed=native/resistance_zstd.c");
}
