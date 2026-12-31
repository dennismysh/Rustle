//! The command line with arguments that people and scripts really give it.
use std::path::PathBuf;
use std::process::Command;

fn folder(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("rustle-cli-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("t.csv"), "id,n\n1,5\n2,6\n").unwrap();
    std::fs::write(
        d.join("q.rustle"),
        "table t { key id: Id  n: Int }\nparam least: Int = 0\nt | where n > least | count",
    )
    .unwrap();
    d
}

/// Whether it worked, and what it said.
fn rustle(d: &PathBuf, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_rustle")).current_dir(d).args(args).output().unwrap();
    (o.status.success(), String::from_utf8_lossy(&[o.stdout, o.stderr].concat()).into_owned())
}

#[test]
fn options_can_have_an_equals_sign() {
    let d = folder("equals");
    for (args, want) in [
        (&["run", "q.rustle", "--least=5", "--max-time=30s"][..], "{\"value\":1}\n"),
        (&["run", "q.rustle", "--least", "5"], "{\"value\":1}\n"),
        (&["run", "q.rustle", "--show=18446744073709551615", "--format=json"], "{\"value\":2}\n"),
        (&["--version"], concat!("rustle ", env!("CARGO_PKG_VERSION"), "\n")),
    ] {
        assert_eq!(rustle(&d, args), (true, want.into()), "{args:?}");
    }
    assert!(rustle(&d, &["run", "--help"]).1.starts_with("Rustle: a typed"));
}

#[test]
fn an_address_that_cannot_be_opened_keeps_its_password() {
    let d = folder("address");
    for command in ["run", "check", "explain", "why"] {
        let (ok, said) = rustle(&d, &[command, "q.rustle", "--data", "postgress://me:secret@host/shop?key=secret"]);
        assert!(command == "check" || !ok && said.contains("can't open postgress://host/shop:"), "{said}");
        assert!(!said.contains("secret"), "{said}");
    }
    let (ok, said) = rustle(&d, &["init", "--data=redis://me:secret@host"]);
    assert!(!ok && said.contains("can't open redis://host:") && !said.contains("secret"), "{said}");
}

#[test]
fn odd_values_are_explained() {
    let d = folder("odd");
    let (ok, said) = rustle(&d, &["run", "q.rustle", "--threads", "99999999999"]);
    assert!(!ok && said.contains("from 1 to 1024"), "{said}");
    // As Notepad saves it.
    let text = std::fs::read_to_string(d.join("q.rustle")).unwrap();
    std::fs::write(d.join("mark.rustle"), format!("\u{feff}{text}")).unwrap();
    assert_eq!(rustle(&d, &["run", "mark.rustle"]), (true, "{\"value\":2}\n".into()));
}

#[cfg(unix)]
#[test]
fn arguments_that_are_no_text_are_explained() {
    use std::os::unix::ffi::OsStrExt;
    let odd = std::ffi::OsStr::from_bytes(b"\xff.rustle");
    let o = Command::new(env!("CARGO_BIN_EXE_rustle")).arg("run").arg(odd).output().unwrap();
    let said = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && said.contains("isn't text in UTF-8"), "{said}");
}
