use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=assets/icon.ico");
    println!("cargo:rerun-if-changed=build.rs");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os != "windows" {
        return;
    }

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let ico_path = manifest_dir.join("assets").join("icon.ico");
    if !ico_path.exists() {
        panic!("Missing Windows icon file at {}", ico_path.display());
    }

    let ico_escaped = ico_path
        .to_string_lossy()
        .replace('\\', "\\\\")
        .replace('"', "\\\"");

    let rc_content = format!(
        "1 ICON \"{}\"\n\
         1 VERSIONINFO\n\
         FILEVERSION 0,1,0,0\n\
         PRODUCTVERSION 0,1,0,0\n\
         BEGIN\n\
           BLOCK \"StringFileInfo\"\n\
           BEGIN\n\
             BLOCK \"040904B0\"\n\
             BEGIN\n\
               VALUE \"FileDescription\", \"Discord <-> Stoat Relay\"\n\
               VALUE \"ProductName\", \"Discord Stoat Relay\"\n\
               VALUE \"FileVersion\", \"0.1.0\"\n\
               VALUE \"ProductVersion\", \"0.1.0\"\n\
               VALUE \"OriginalFilename\", \"discord-stoat-relay.exe\"\n\
             END\n\
           END\n\
           BLOCK \"VarFileInfo\"\n\
           BEGIN\n\
             VALUE \"Translation\", 0x0409, 1200\n\
           END\n\
         END\n",
        ico_escaped
    );

    let rc_path = out_dir.join("app_icon.rc");
    fs::write(&rc_path, rc_content).expect("Failed writing app_icon.rc");

    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    if target_env == "msvc" {
        let res_path = out_dir.join("app_icon.res");
        let rc_tool = if cfg!(windows) { "rc.exe" } else { "llvm-rc" };
        let status = Command::new(rc_tool)
            .arg(format!("/fo{}", res_path.display()))
            .arg(&rc_path)
            .status()
            .unwrap_or_else(|e| panic!("Failed running {}: {}", rc_tool, e));
        if !status.success() {
            panic!("{} failed with status {}", rc_tool, status);
        }
        println!(
            "cargo:rustc-link-arg-bin=discord-stoat-relay={}",
            res_path.display()
        );
    } else {
        let obj_path = out_dir.join("app_icon.o");
        let windres_candidates = ["x86_64-w64-mingw32-windres", "llvm-windres", "windres"];
        let mut ok = false;
        for tool in windres_candidates {
            if let Ok(st) = Command::new(tool)
                .arg("-i")
                .arg(&rc_path)
                .arg("-o")
                .arg(&obj_path)
                .arg("-O")
                .arg("coff")
                .status()
            {
                if st.success() {
                    ok = true;
                    break;
                }
            }
        }
        if !ok {
            panic!("Failed compiling Windows icon resource with windres / llvm-windres");
        }
        println!(
            "cargo:rustc-link-arg-bin=discord-stoat-relay={}",
            obj_path.display()
        );
    }
}
