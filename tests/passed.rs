//! Checks of the data are remembered for as long as the files stay as they were.
use std::path::Path;
use std::process::Command;
use std::time::Duration;

const SHOP: &str = "table shops { key id: Int  name: Text }\n\
                    table sales { key id: Int  shop: shops  amount: Decimal }\n";

fn run(d: &Path, schema: &str) -> Result<String, String> {
    std::fs::write(d.join("q.rustle"), format!("{schema}sales | select {{ id, shop.name, amount }} | sort id"))
        .unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_rustle"));
    let out = c.arg("run").arg(d.join("q.rustle")).args(["--format", "csv"]).env("XDG_CACHE_HOME", d.join("cache"));
    let out = out.env("LOCALAPPDATA", d.join("cache")).output().unwrap();
    let text = |b: &[u8]| String::from_utf8(b.to_vec()).unwrap();
    if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr)) }
}

fn known(d: &Path) -> usize {
    std::fs::read_dir(d.join("cache/rustle/checked")).map_or(0, |d| d.count())
}

fn wait() {
    // A file that has just changed isn't remembered, because another change right after could look the same.
    std::thread::sleep(Duration::from_millis(2100));
}

#[test]
fn a_changed_file_is_checked_again() {
    let d = std::env::temp_dir().join(format!("rustle-passed-{}", std::process::id()));
    std::fs::remove_dir_all(&d).ok();
    std::fs::create_dir_all(&d).unwrap();
    let write = |name: &str, text: &str| std::fs::write(d.join(name), text).unwrap();
    let good = "id,shop,amount\n1,1,2.50\n2,2,3.00\n";
    write("shops.csv", "id,name\n1,North\n2,South\n");
    write("sales.csv", good);

    let want = "id,name,amount\n1,North,2.5\n2,South,3\n";
    assert_eq!(run(&d, SHOP).unwrap(), want);
    assert_eq!(known(&d), 0, "the files are too new");
    wait();
    assert_eq!(run(&d, SHOP).unwrap(), want);
    assert_eq!(known(&d), 3, "two tables and a reference");
    assert_eq!(run(&d, SHOP).unwrap(), want);
    assert_eq!(known(&d), 3);

    // As long as before, and with the old time set again.
    let old = std::fs::metadata(d.join("sales.csv")).unwrap().modified().unwrap();
    write("sales.csv", "id,shop,amount\n1,1,2.50\n1,2,3.00\n");
    std::fs::File::options().write(true).open(d.join("sales.csv")).unwrap().set_modified(old).unwrap();
    if cfg!(unix) {
        assert!(run(&d, SHOP).unwrap_err().contains("more than one row has the key 1"));
    }
    write("sales.csv", "id,shop,amount\n1,1,2.50\n2,3,3.00\n");
    wait();
    // What fails isn't remembered.
    for _ in 0..2 {
        assert!(run(&d, SHOP).unwrap_err().contains("`sales.shop` refers to 3"));
    }
    // The other side of a reference counts too.
    write("sales.csv", good);
    write("shops.csv", "id,name\n1,North\n");
    assert!(run(&d, SHOP).unwrap_err().contains("`sales.shop` refers to 2"));

    // So does what the schema asks for.
    write("shops.csv", "id,name\n1,North\n2,South\n");
    write("sales.csv", "id,shop,amount\n1,1,2.50\n1,2,3.00\n");
    wait();
    let loose = SHOP.replace("key id: Int  shop", "key (id, shop)  id: Int  shop");
    assert_eq!(run(&d, &loose).unwrap(), "id,name,amount\n1,North,2.5\n1,South,3\n");
    assert!(run(&d, SHOP).unwrap_err().contains("more than one row has the key 1"));
    std::fs::remove_dir_all(&d).ok();
}
