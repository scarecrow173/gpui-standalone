#![allow(clippy::disallowed_methods, reason = "build scripts are exempt")]

use std::{
    env, fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "runtime_shaders")]
const PRECOMPILED_SHADER_FILE: &str = "stitched_shaders.metal";
#[cfg(not(feature = "runtime_shaders"))]
const PRECOMPILED_SHADER_FILE: &str = "shaders.metallib";

/// Builds that target Apple platforms embed compiled Metal shaders.
///
/// On macOS they are compiled with `xcrun metal` and `xcrun metallib`. Other hosts
/// (e.g. cross-compiling from Linux) have no Metal toolchain, so set `GPUI_SHADERS_DIR`
/// to a directory containing `shaders.metallib` (or `stitched_shaders.metal` when the
/// `runtime_shaders` feature is enabled) from `gpui_platform_apple`'s `OUT_DIR` in a
/// macOS build.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DOCS_RS");
    println!("cargo:rerun-if-env-changed=GPUI_SHADERS_DIR");

    let targets_apple =
        env::var("CARGO_CFG_TARGET_OS").is_ok_and(|os| matches!(os.as_str(), "macos" | "ios"));
    if !targets_apple {
        return;
    }

    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR is set"));

    // docs.rs builds Apple targets on a Linux host, which has no Metal compiler.
    // Rustdoc only needs the files that `metal_renderer` includes to exist.
    if env::var_os("DOCS_RS").is_some() {
        write_placeholder_shaders(&out_dir);
        return;
    }

    if let Some(shaders_dir) = env::var_os("GPUI_SHADERS_DIR") {
        copy_precompiled_shaders(Path::new(&shaders_dir), &out_dir);
        return;
    }

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    apple_build::run();

    #[cfg(not(any(target_os = "macos", target_os = "ios")))]
    {
        let debug_assertions = env::var_os("CARGO_CFG_DEBUG_ASSERTIONS").is_some();
        if debug_assertions {
            write_placeholder_shaders(&out_dir);
        } else {
            panic!(
                "Release builds for Apple targets compile Metal shaders with xcrun metal, \
                 which only runs on macOS. Set GPUI_SHADERS_DIR to a directory containing \
                 {PRECOMPILED_SHADER_FILE} from gpui_platform_apple's OUT_DIR in a macOS build."
            );
        }
    }
}

fn copy_precompiled_shaders(shaders_dir: &Path, out_dir: &Path) {
    println!("cargo:rerun-if-changed={}", shaders_dir.display());
    let source = shaders_dir.join(PRECOMPILED_SHADER_FILE);
    fs::copy(&source, out_dir.join(PRECOMPILED_SHADER_FILE)).unwrap_or_else(|error| {
        panic!(
            "Failed to copy {} from GPUI_SHADERS_DIR: {error}",
            source.display()
        )
    });
}

/// Lets debug and docs builds for Apple targets succeed on hosts without `xcrun metal`.
/// The resulting binary cannot create a Metal renderer.
fn write_placeholder_shaders(out_dir: &Path) {
    for name in ["shaders.metallib", "stitched_shaders.metal"] {
        let path = out_dir.join(name);
        fs::write(&path, [])
            .unwrap_or_else(|error| panic!("failed to write {}: {error}", path.display()));
    }
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
mod apple_build {
    #[cfg(not(feature = "runtime_shaders"))]
    use std::ffi::OsString;
    use std::{
        env,
        path::{Path, PathBuf},
    };

    use cbindgen::Config;

    pub(super) fn run() {
        let header_path = generate_shader_bindings();

        #[cfg(feature = "runtime_shaders")]
        emit_stitched_shaders(&header_path);
        #[cfg(not(feature = "runtime_shaders"))]
        compile_metal_shaders(&header_path);
    }

    fn generate_shader_bindings() -> PathBuf {
        let output_path = PathBuf::from(env::var("OUT_DIR").unwrap()).join("scene.h");

        let gpui_dir = find_gpui_crate_dir();

        let mut config = Config {
            include_guard: Some("SCENE_H".into()),
            language: cbindgen::Language::C,
            no_includes: true,
            ..Default::default()
        };
        config.export.include.extend([
            "Bounds".into(),
            "Corners".into(),
            "Edges".into(),
            "Size".into(),
            "Pixels".into(),
            "Hsla".into(),
            "ContentMask".into(),
            "Uniforms".into(),
            "AtlasTile".into(),
            "GlobalInputIndex".into(),
            "PathTileInputIndex".into(),
            "PathTile".into(),
            "PathCurve".into(),
            "PathPaint".into(),
            "ShadowInputIndex".into(),
            "Shadow".into(),
            "QuadInputIndex".into(),
            "Underline".into(),
            "UnderlineInputIndex".into(),
            "Quad".into(),
            "BorderStyle".into(),
            "SpriteInputIndex".into(),
            "MonochromeSprite".into(),
            "PolychromeSprite".into(),
            "SurfaceInputIndex".into(),
            "SurfaceBounds".into(),
            "TransformationMatrix".into(),
        ]);
        config.no_includes = true;
        config.enumeration.prefix_with_name = true;

        let mut builder = cbindgen::Builder::new();

        let crate_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());

        // Source files from gpui that define types used in shaders
        let gpui_src_paths = [
            gpui_dir.join("src/scene.rs"),
            gpui_dir.join("src/geometry.rs"),
            gpui_dir.join("src/color.rs"),
            gpui_dir.join("src/window.rs"),
            gpui_dir.join("src/platform.rs"),
        ];

        // Source files from this crate
        let local_src_paths = [crate_dir.join("src/metal_renderer.rs")];

        for src_path in gpui_src_paths.iter().chain(local_src_paths.iter()) {
            println!("cargo:rerun-if-changed={}", src_path.display());
            builder = builder.with_src(src_path);
        }

        builder
            .with_config(config)
            .generate()
            .expect("Unable to generate bindings")
            .write_to_file(&output_path);

        output_path
    }

    /// Returns the source directory of the `gpui` package that Cargo resolved,
    /// including one replaced with `[patch]`.
    ///
    /// `gpui` declares `links = "gpui"`, and its build script passes its
    /// manifest directory as `root` metadata, which Cargo exposes here as
    /// `DEP_GPUI_ROOT`. A build script must not run `cargo metadata` instead:
    /// the outer Cargo holds the package cache lock that the nested command
    /// waits for.
    fn find_gpui_crate_dir() -> PathBuf {
        println!("cargo::rerun-if-env-changed=DEP_GPUI_ROOT");
        let root = env::var_os("DEP_GPUI_ROOT")
            .expect("gpui's build script passes its source directory as `root` metadata");
        PathBuf::from(root)
    }

    /// To enable runtime compilation, we need to "stitch" the shaders file with the generated header
    /// so that it is self-contained.
    #[cfg(feature = "runtime_shaders")]
    fn emit_stitched_shaders(header_path: &Path) {
        fn stitch_header(header: &Path, shader_path: &Path) -> std::io::Result<PathBuf> {
            let header_contents = std::fs::read_to_string(header)?;
            let shader_contents = std::fs::read_to_string(shader_path)?;
            let stitched_contents = format!("{header_contents}\n{shader_contents}");
            let out_path =
                PathBuf::from(env::var("OUT_DIR").unwrap()).join("stitched_shaders.metal");
            std::fs::write(&out_path, stitched_contents)?;
            Ok(out_path)
        }
        let shader_source_path = "./src/shaders.metal";
        let shader_path = PathBuf::from(shader_source_path);
        stitch_header(header_path, &shader_path).unwrap();
        println!("cargo:rerun-if-changed={shader_source_path}");
    }

    #[cfg(not(feature = "runtime_shaders"))]
    fn compile_metal_shaders(header_path: &Path) {
        use std::process::{self, Command};

        println!("cargo:rerun-if-env-changed=SDKROOT");
        println!("cargo:rerun-if-env-changed=DEVELOPER_DIR");

        // Build scripts run on the host, so the target platform must come from
        // Cargo's environment rather than `cfg!`. The target environment, not the
        // target name, identifies simulators: `x86_64-apple-ios` has no `-sim` suffix.
        let target_os = env::var("CARGO_CFG_TARGET_OS")
            .expect("Cargo sets CARGO_CFG_TARGET_OS for build scripts");
        let target_env = env::var("CARGO_CFG_TARGET_ENV")
            .expect("Cargo sets CARGO_CFG_TARGET_ENV for build scripts");
        let (sdk, minimum_version_argument) = match (target_os.as_str(), target_env.as_str()) {
            ("macos", _) => ("macosx", "-mmacosx-version-min=12.0"),
            ("ios", "sim") => ("iphonesimulator", "-mios-simulator-version-min=15.0"),
            ("ios", "") => ("iphoneos", "-mios-version-min=15.0"),
            _ => {
                println!(
                    "cargo::error=unsupported Metal shader target: target_os={target_os}, target_env={target_env}"
                );
                process::exit(1);
            }
        };

        let sdk = if target_os == "macos" {
            env::var_os("SDKROOT").unwrap_or_else(|| OsString::from(sdk))
        } else {
            OsString::from(sdk)
        };

        let shader_path = "./src/shaders.metal";
        let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
        let air_output_path = out_dir.join("shaders.air");
        let metallib_output_path = out_dir.join("shaders.metallib");
        println!("cargo:rerun-if-changed={}", shader_path);

        // The metal compiler records the resolved absolute path of its input
        // unconditionally. Compile a copy staged in OUT_DIR so the recorded
        // location is the build's canonical output directory, never the
        // checkout (corgi rejects artifacts that embed the build path).
        let staged_shader_path = out_dir.join("shaders.metal");
        std::fs::copy(shader_path, &staged_shader_path).unwrap();

        // When targeting macOS 12+, both `metal` and `metallib` also record
        // their working directory in the metallib. Run them from OUT_DIR so
        // that path isn't the checkout either.
        let output = Command::new("xcrun")
            .current_dir(&out_dir)
            .arg("-sdk")
            .arg(&sdk)
            .args([
                "metal",
                "-gline-tables-only",
                minimum_version_argument,
                "-MO",
                "-c",
            ])
            .arg(&staged_shader_path)
            .args(["-include", header_path.to_str().unwrap(), "-o"])
            .arg(&air_output_path)
            .output()
            .unwrap();

        if !output.status.success() {
            println!(
                "cargo::error=metal shader compilation failed:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            process::exit(1);
        }

        let output = Command::new("xcrun")
            .current_dir(&out_dir)
            .arg("-sdk")
            .arg(&sdk)
            .arg("metallib")
            .arg(&air_output_path)
            .arg("-o")
            .arg(metallib_output_path)
            .output()
            .unwrap();

        if !output.status.success() {
            println!(
                "cargo::error=metallib compilation failed:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            process::exit(1);
        }

        // Nothing reads the .air intermediate after this point.
        std::fs::remove_file(&air_output_path).unwrap();
    }
}
