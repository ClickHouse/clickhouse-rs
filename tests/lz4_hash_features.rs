use std::process::Command;

fn twox_hash_features(args: &[&str]) -> Vec<String> {
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["tree", "--offline", "-p", "clickhouse", "-e", "normal"])
        .args(["--prefix", "none", "--format", "{p}|{f}"])
        .args(args)
        .output()
        .expect("could not run cargo tree");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with("twox-hash "))
        .map(|line| line.split_once('|').unwrap().1.to_owned())
        .collect()
}

#[test]
fn default_lz4_needs_only_xxhash32() {
    assert_eq!(twox_hash_features(&[]), ["xxhash32"]);
}

#[test]
fn disabling_lz4_removes_twox_hash() {
    assert!(twox_hash_features(&["--no-default-features"]).is_empty());
}
