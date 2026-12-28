fn main() {
    #[cfg(target_os = "macos")]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rerun-if-changed=src/frontmost.m");
        println!("cargo:rerun-if-changed=src/guardian_prompt.m");
        cc::Build::new()
            .file("src/frontmost.m")
            .file("src/guardian_prompt.m")
            .flag("-fobjc-arc")
            .compile("frontmost");
        println!("cargo:rustc-link-lib=framework=LocalAuthentication");
        println!("cargo:rustc-link-lib=framework=LocalAuthenticationEmbeddedUI");
        println!("cargo:rustc-link-lib=framework=Security");
        println!("cargo:rustc-link-lib=framework=AppKit");
        println!("cargo:rustc-link-lib=framework=ApplicationServices");
    }
}
