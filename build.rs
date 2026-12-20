use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let go2rtc_dir = manifest_dir.join("go2rtc");
    let archive = out_dir.join("libgo2rtc_ffi.a");

    println!("cargo:rerun-if-changed=go2rtc/cmd/go2rtc-ffi/main.go");
    println!("cargo:rerun-if-changed=go2rtc/go.mod");
    println!("cargo:rerun-if-changed=go2rtc/go.sum");
    println!("cargo:rerun-if-changed=go2rtc/internal");
    println!("cargo:rerun-if-changed=go2rtc/pkg");
    println!("cargo:rerun-if-changed=go2rtc/internal/embedded/embedded.go");
    println!("cargo:rerun-if-changed=go2rtc/internal/app/app.go");
    println!("cargo:rerun-if-env-changed=CC");

    let mut cmd = Command::new("go");
    cmd.current_dir(&go2rtc_dir)
        .env("CGO_ENABLED", "1")
        .args([
            "build",
            "-buildvcs=false",
            "-buildmode=c-archive",
            "-o",
            archive.to_str().unwrap(),
            "./cmd/go2rtc-ffi",
        ]);
    if env::var_os("CC").is_none() {
        cmd.env("CC", "cc");
    }

    let status = cmd
        .status()
        .expect("failed to run go build for embedded go2rtc");

    if !status.success() {
        panic!("go build for embedded go2rtc failed with {status}");
    }

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=go2rtc_ffi");

    for lib in ["pthread", "dl", "m"] {
        println!("cargo:rustc-link-lib=dylib={lib}");
    }
}
