//! The contract a program such as Waxbill relies on: with every answer given as a flag, Serval runs without a
//! terminal and never prompts; `--progress json` writes JSON events on stderr; a conflict stops the run before
//! writing anything with exit code 3 and a `needs` event.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

fn serval(args: &[&str], dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_serval"))
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .output()
        .expect("serval runs")
}

fn events(output: &Output) -> Vec<serde_json::Value> {
    String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

#[test]
fn observe_and_init_keep_exif_midnight() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let media = dir.join("media");
    fs::create_dir(&media).unwrap();
    fs::write(
        media.join("a.jpg"),
        include_bytes!("fixtures/exif-midnight.jpg"),
    )
    .unwrap();
    let run = |args: &[&str], prefix: &str| {
        let out = serval(args, dir);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let table = events(&out)
            .into_iter()
            .find(|e| {
                e["serval"] == "output"
                    && e["kind"] == "csv"
                    && Path::new(e["path"].as_str().unwrap())
                        .file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(prefix)
            })
            .unwrap();
        fs::read_to_string(dir.join(table["path"].as_str().unwrap())).unwrap()
    };
    let observe = |output: &str, sidecar: bool| {
        let mut args = vec!["observe", "media", "-o", output, "--progress", "json"];
        if sidecar {
            args.push("--xmp");
        }
        run(&args, "tags_")
    };
    let init = |output: &str| {
        run(
            &["xmp", "init", "media", "-o", output, "--progress", "json"],
            "xmp_init_",
        )
    };
    let datetime = "2024-10-19 00:00:00";
    let from_media = observe("embedded", false);
    assert!(from_media.contains(datetime), "{from_media}");
    let initialized = init("new");
    assert!(initialized.contains(datetime), "{initialized}");
    let xmp = media.join("a.jpg.xmp");
    let sidecar = fs::read_to_string(&xmp).unwrap();
    let labels = serval(&["xmp", "get", "media/a.jpg.xmp"], dir);
    assert!(labels.status.success());
    let labels: serde_json::Value = serde_json::from_slice(&labels.stdout).unwrap();
    assert_eq!(labels["labels"]["datetime"], datetime);
    let from_new_sidecar = observe("new_sidecar", true);
    assert!(from_new_sidecar.contains(datetime), "{from_new_sidecar}");

    // Older versions wrote a date-only sidecar for the same embedded midnight.
    let date_only = sidecar.replace("2024-10-19T00:00:00", "2024-10-19");
    fs::write(&xmp, &date_only).unwrap();
    let from_old_sidecar = observe("old_sidecar", true);
    assert!(from_old_sidecar.contains(datetime), "{from_old_sidecar}");
    assert!(init("existing").contains(datetime));
    assert_eq!(fs::read_to_string(&xmp).unwrap(), date_only);

    for (mode, path, sidecar_mode) in [
        ("media-list", "a.jpg", false),
        ("media-as-xmp", "a.jpg", true),
        ("xmp-list", "a.jpg.xmp", true),
    ] {
        fs::write(media.join("paths.csv"), format!("path\n{path}\n")).unwrap();
        let mut args = vec![
            "observe",
            "--files-from",
            "media/paths.csv",
            "-o",
            mode,
            "--progress",
            "json",
        ];
        if sidecar_mode {
            args.push("-x");
        }
        assert!(run(&args, "tags_").contains(datetime));
    }
    let get = serval(&["xmp", "get", "media/a.jpg.xmp"], dir);
    let labels: serde_json::Value = serde_json::from_slice(&get.stdout).unwrap();
    assert_eq!(labels["labels"]["datetime"], datetime);
    let written = set_edits(
        dir,
        &[serde_json::json!({
            "path":"media/a.jpg.xmp", "expect":{"datetime":datetime}, "set":{"species":["Fox"]}
        })],
    );
    let state: serde_json::Value = serde_json::from_slice(&written.stdout).unwrap();
    assert_eq!(state["result"], "written");
    assert_eq!(state["labels"]["datetime"], datetime);
    let edited = fs::read_to_string(&xmp).unwrap();
    assert!(edited.contains("2024-10-19") && !edited.contains("2024-10-19T00:00:00"));

    // A different date in a sidecar cannot be repaired using the media's time.
    let changed = date_only.replace("2024-10-19", "2024-10-20");
    fs::write(&xmp, &changed).unwrap();
    let corrected_date = observe("different_date", true);
    assert!(!corrected_date.contains("00:00:00"), "{corrected_date}");
    assert_eq!(fs::read_to_string(&xmp).unwrap(), changed);

    let corrected_time = sidecar.replace("T00:00:00", "T08:30:45");
    fs::write(&xmp, &corrected_time).unwrap();
    let observed = observe("corrected_time", true);
    assert!(observed.contains("2024-10-19 08:30:45"), "{observed}");
    assert_eq!(fs::read_to_string(&xmp).unwrap(), corrected_time);

    // Replace the raw EXIF time in place to keep the JPEG fixture and its offsets valid.
    let mut daytime = include_bytes!("fixtures/exif-midnight.jpg").to_vec();
    let mut replaced = 0;
    while let Some(offset) = daytime.windows(8).position(|s| s == b"00:00:00") {
        daytime[offset..offset + 8].copy_from_slice(b"12:34:56");
        replaced += 1;
    }
    assert!(replaced > 0);
    fs::write(media.join("a.jpg"), daytime).unwrap();
    fs::write(&xmp, date_only).unwrap();
    let get = serval(&["xmp", "get", "media/a.jpg.xmp"], dir);
    let labels: serde_json::Value = serde_json::from_slice(&get.stdout).unwrap();
    assert_eq!(labels["labels"]["datetime"], "2024-10-19");
}

#[test]
fn runs_without_a_terminal_and_reports_decisions() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("work");
    fs::create_dir_all(dir.join("data/dep1")).unwrap();

    // capture: all answers as flags
    let media = dir.join("data/dep1/a.jpg");
    fs::write(&media, "jpeg").unwrap();
    fs::write(dir.join("data/dep1/a.jpg.xmp"), "<x:xmpmeta/>").unwrap();
    let csv = format!(
        "path,datetime,species,individual\n{p},2024-01-01 08:00:00,Fox,\n",
        p = media.display()
    );
    fs::write(dir.join("tags.csv"), &csv).unwrap();
    let out = serval(
        &[
            "capture",
            "tags.csv",
            "--min-gap",
            "30",
            "--measure-from",
            "last-record",
            "--by",
            "species",
            "--deployment-level",
            "2",
            "--event",
            "-o",
            "cap",
            "--progress",
            "json",
        ],
        &dir,
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ev = events(&out);
    assert_eq!(ev[0]["serval"], "hello");
    assert_eq!(ev[0]["protocol"], 1);
    assert!(ev.iter().any(|e| e["serval"] == "output"));
    // The time column is `datetime`, as in tags.csv: Caracal reads these tables by that name.
    for prefix in ["temporal-independence", "events"] {
        let table = fs::read_dir(dir.join("cap"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.file_name().unwrap().to_string_lossy().starts_with(prefix))
            .unwrap();
        let header = fs::read_to_string(&table).unwrap();
        let header = header
            .trim_start_matches('\u{feff}')
            .lines()
            .next()
            .unwrap()
            .to_string();
        assert!(
            header.split(',').any(|c| c == "datetime"),
            "{prefix}: {header}"
        );
    }

    // extract: a differing target without --on-existing stops with exit code 3, nothing written
    let extract = |extra: &[&str]| {
        let mut args = vec![
            "extract",
            "tags.csv",
            "-f",
            "species",
            "-v",
            "Fox",
            "--keep-dirs",
            "0",
        ];
        args.extend_from_slice(&["-o", "out", "--progress", "json"]);
        args.extend_from_slice(extra);
        serval(&args, &dir)
    };
    assert!(extract(&[]).status.success());
    fs::write(dir.join("out/a.jpg.xmp"), "edited").unwrap();
    let out = extract(&[]);
    assert_eq!(out.status.code(), Some(3));
    let needs = events(&out)
        .into_iter()
        .find(|e| e["serval"] == "needs")
        .unwrap();
    assert_eq!(needs["count"], 1);
    assert_eq!(needs["items"][0]["reasons"][0], "sidecar-differs");
    assert_eq!(
        fs::read_to_string(dir.join("out/a.jpg.xmp")).unwrap(),
        "edited"
    );

    // the same run with the decision as a flag
    assert!(extract(&["--on-existing", "replace"]).status.success());
    assert_eq!(
        fs::read_to_string(dir.join("out/a.jpg.xmp")).unwrap(),
        "<x:xmpmeta/>"
    );
}

#[test]
fn capture_can_include_quality_tags_but_never_missing_targets() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let mut csv = String::from("path,datetime,species\n");
    for (name, target) in [
        ("null", ""),
        ("empty", "\"\""),
        ("spaces", "   "),
        ("quality", "Blank"),
        ("lower", "blank"),
        ("species", "Fox"),
    ] {
        csv.push_str(&format!("data/D/{name}.jpg,2026-01-01 10:00:00,{target}\n"));
    }
    fs::write(dir.join("tags.csv"), csv).unwrap();
    for output in ["default", "all"] {
        let mut args = vec![
            "capture",
            "tags.csv",
            "--deployment-level",
            "1",
            "--event",
            "-o",
            output,
        ];
        if output == "all" {
            args.push("--no-exclude");
        }
        let out = serval(&args, dir);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let read = |table: &str| {
            fs::read_to_string(dir.join(output).join(format!("{table}_species_30m_LR.csv")))
                .unwrap()
        };
        let events = read("events");
        assert_eq!(events.lines().count(), 7);
        let assigned: Vec<_> = events
            .lines()
            .skip(1)
            .filter(|row| !row.ends_with(','))
            .map(|row| row.split_once(',').unwrap().0)
            .collect();
        let mut expected = vec!["data/D/species.jpg", "data/D/lower.jpg"];
        if output == "all" {
            expected.insert(0, "data/D/quality.jpg");
        }
        assert_eq!(assigned, expected);
        assert_eq!(
            read("temporal-independence").lines().count(),
            expected.len() + 1
        );
    }
}

#[test]
fn capture_orders_events_by_group_and_preserves_tied_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    // The rolling window used to number Fox before Alpaca despite the CSV sort.
    fs::write(
        dir.join("tags.csv"),
        "path,datetime,species,individual\n\
         data/D/z.jpg,2026-01-01 10:00:00,Fox,\n\
         data/D/a.jpg,2026-01-01 10:00:00,Fox,\n\
         data/D/a.jpg,2026-01-01 10:00:00,Alpaca,\n\
         data/D/b.jpg,2026-01-01 10:00:00,Blank,\n",
    )
    .unwrap();
    for (method, suffix) in [("last-record", "LR"), ("last-independent", "LIR")] {
        let run = |extra: &[&str]| {
            let mut args = vec!["capture", "tags.csv", "--measure-from", method];
            args.extend_from_slice(&["--deployment-level", "1"]);
            args.extend_from_slice(extra);
            let out = serval(&args, dir);
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let read = |table: &str| {
            fs::read_to_string(dir.join(format!("out/{table}_species_30m_{suffix}.csv"))).unwrap()
        };
        run(&["--event", "-o", "out"]);
        let events = read("events");
        assert_eq!(
            events.lines().skip(1).collect::<Vec<_>>(),
            [
                "data/D/a.jpg,D,2026-01-01 10:00:00,Alpaca,1",
                "data/D/b.jpg,D,2026-01-01 10:00:00,Blank,",
                "data/D/z.jpg,D,2026-01-01 10:00:00,Fox,2",
                "data/D/a.jpg,D,2026-01-01 10:00:00,Fox,2",
            ]
        );
        let first = read("temporal-independence");
        assert!(first.lines().last().unwrap().starts_with("data/D/z.jpg,"));
        run(&["-o", "counts"]);
        let counts = dir.join(format!(
            "counts/temporal-independence_species_30m_{suffix}.csv"
        ));
        assert_eq!(fs::read_to_string(counts).unwrap(), first);
    }
}

#[test]
fn set_leaves_files_that_changed_since_shown_untouched() {
    let tmp = tempfile::tempdir().unwrap();
    let xmp = tmp.path().join("a.jpg.xmp");
    fs::write(
        &xmp,
        r#"<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">
        <rdf:Description rdf:about="" xmlns:lr="http://ns.adobe.com/lightroom/1.0/">
        <lr:hierarchicalSubject><rdf:Bag><rdf:li>Species|Fox</rdf:li></rdf:Bag></lr:hierarchicalSubject>
        </rdf:Description></rdf:RDF></x:xmpmeta>"#,
    )
    .unwrap();
    let set = |values: &str, expect: &str| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_serval"))
            .args(["xmp", "set", "--backup", "first"])
            .current_dir(tmp.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let edit = serde_json::json!({
            "path": "a.jpg.xmp",
            "expect": {"species": serde_json::from_str::<serde_json::Value>(expect).unwrap()},
            "set": {"species": serde_json::from_str::<serde_json::Value>(values).unwrap()},
        });
        writeln!(child.stdin.take().unwrap(), "{edit}").unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let backups = || {
        fs::read_dir(tmp.path())
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().extension().unwrap() == "backup")
            .count()
    };

    let original = fs::read_to_string(&xmp).unwrap();
    let result = set(r#"["Red fox"]"#, r#"["Wolf"]"#);
    assert_eq!(result["result"], "conflict");
    assert_eq!(result["labels"]["species"][0], "Fox");
    assert_eq!(fs::read_to_string(&xmp).unwrap(), original);

    assert_eq!(set(r#"["Red fox"]"#, r#"["Fox"]"#)["result"], "written");
    assert_eq!(set(r#"["Deer"]"#, r#"["Red fox"]"#)["result"], "written");
    // --backup first: only the original is kept
    assert_eq!(backups(), 1);
}

fn set_edits(dir: &Path, edits: &[serde_json::Value]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_serval"))
        .args(["xmp", "set", "--backup", "first"])
        .current_dir(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for edit in edits {
        writeln!(stdin, "{edit}").unwrap();
    }
    drop(stdin);
    child.wait_with_output().unwrap()
}

fn empty_xmp(path: &Path) {
    fs::write(path, r#"<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"><rdf:Description rdf:about="" xmlns:exif="http://ns.adobe.com/exif/1.0/" exif:DateTimeOriginal="2023-12-08"/></rdf:RDF></x:xmpmeta>"#).unwrap();
}

#[test]
fn set_groups_relative_and_absolute_aliases_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let xmp = tmp.path().join("a.jpg.xmp");
    empty_xmp(&xmp);
    let out = set_edits(
        tmp.path(),
        &[
            serde_json::json!({"path": "a.jpg.xmp", "set": {"species": ["Fox"]}}),
            serde_json::json!({"path": xmp, "set": {"rating": 3}}),
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let states: Vec<serde_json::Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0]["result"], "written");
    assert_eq!(states[0]["labels"]["species"], serde_json::json!(["Fox"]));
    assert_eq!(states[0]["labels"]["rating"], 3);
    let out = serval(&["xmp", "get", "a.jpg.xmp"], tmp.path());
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["labels"], states[0]["labels"]);
}

#[test]
fn set_accepts_date_only_expectations_returned_by_get() {
    let tmp = tempfile::tempdir().unwrap();
    empty_xmp(&tmp.path().join("a.jpg.xmp"));
    let out = serval(&["xmp", "get", "a.jpg.xmp"], tmp.path());
    assert!(out.status.success());
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["labels"]["datetime"], "2023-12-08");
    let out = set_edits(
        tmp.path(),
        &[serde_json::json!({
            "path": "a.jpg.xmp", "expect": state["labels"], "set": {"species": ["Fox"]}
        })],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["result"], "written");
    assert_eq!(state["labels"]["datetime"], "2023-12-08");
    let out = set_edits(
        tmp.path(),
        &[serde_json::json!({
            "path": "a.jpg.xmp", "set": {"datetime": "2023-12-09"}
        })],
    );
    assert!(
        !out.status.success(),
        "new assignments must still require a time"
    );
}

#[test]
fn write_accepts_equivalent_integral_decimal_ratings() {
    let tmp = tempfile::tempdir().unwrap();
    empty_xmp(&tmp.path().join("a.jpg.xmp"));
    fs::write(
        tmp.path().join("tags.csv"),
        "path,species,rating\na.jpg,Fox,3.0\na.jpg,Wolf,3\n",
    )
    .unwrap();
    let out = serval(&["xmp", "write", "tags.csv"], tmp.path());
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = serval(&["xmp", "get", "a.jpg.xmp"], tmp.path());
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["labels"]["rating"], 3);
    assert_eq!(
        state["labels"]["species"],
        serde_json::json!(["Fox", "Wolf"])
    );
}

#[test]
fn invalid_ratings_stop_the_table_before_any_write() {
    let tmp = tempfile::tempdir().unwrap();
    let xmp = tmp.path().join("a.jpg.xmp");
    empty_xmp(&xmp);
    let original = fs::read(&xmp).unwrap();
    for rating in ["3.5", "NaN", "inf", "7", "bad"] {
        fs::write(
            tmp.path().join("tags.csv"),
            format!("path,species,rating\na.jpg,Fox,{rating}\n"),
        )
        .unwrap();
        let out = serval(&["xmp", "write", "tags.csv"], tmp.path());
        assert!(!out.status.success(), "accepted {rating}");
        assert_eq!(fs::read(&xmp).unwrap(), original);
    }
}

#[cfg(unix)]
#[test]
fn set_groups_symlink_aliases_without_replacing_the_link() {
    let tmp = tempfile::tempdir().unwrap();
    let xmp = tmp.path().join("a.jpg.xmp");
    let alias = tmp.path().join("alias.xmp");
    empty_xmp(&xmp);
    std::os::unix::fs::symlink(&xmp, &alias).unwrap();
    let out = set_edits(
        tmp.path(),
        &[
            serde_json::json!({"path": alias, "set": {"species": ["Fox"]}}),
            serde_json::json!({"path": xmp, "set": {"rating": 3}}),
        ],
    );
    assert!(out.status.success());
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["result"], "written");
    assert_eq!(state["labels"]["species"], serde_json::json!(["Fox"]));
    assert_eq!(state["labels"]["rating"], 3);
    assert!(fs::symlink_metadata(&alias).unwrap().is_symlink());
}

#[test]
fn extract_keeps_the_sidecar_in_the_exact_requested_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("a.jpg");
    fs::write(&media, "jpeg").unwrap();
    fs::write(tmp.path().join("a.jpg.XMP"), "<x:xmpmeta/>").unwrap();
    fs::write(
        tmp.path().join("tags.csv"),
        format!("path,species\n{},Fox\n", media.display()),
    )
    .unwrap();
    let out = serval(
        &[
            "extract",
            "tags.csv",
            "-f",
            "species",
            "-v",
            "Fox",
            "--keep-dirs",
            "0",
            "-o",
            "serval_extract",
        ],
        tmp.path(),
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        fs::read_to_string(tmp.path().join("serval_extract/a.jpg.XMP")).unwrap(),
        "<x:xmpmeta/>"
    );
}

#[test]
fn xmp_edits_read_utf16_and_preserve_untouched_labels() {
    let dir = tempfile::tempdir().unwrap();
    let xmp = dir.path().join("good.jpg.xmp");
    let xml = include_str!("../assets/dummy.xmp")
        .replace("<rdf:li>Dummy</rdf:li>", "<rdf:li>Species|藏狐</rdf:li>")
        .replacen("?>", "?>\n<?xml version=\"1.0\" encoding=\"UTF-16\"?>", 1);
    let bytes: Vec<_> = std::iter::once(0xfeffu16)
        .chain(xml.encode_utf16())
        .flat_map(u16::to_le_bytes)
        .collect();
    fs::write(&xmp, bytes).unwrap();
    let observe = serval(
        &["observe", ".", "-x", "--progress", "json", "-o", "out"],
        dir.path(),
    );
    let table = events(&observe)
        .into_iter()
        .find(|e| {
            e["serval"] == "output" && e["path"].as_str().is_some_and(|p| p.contains("tags_"))
        })
        .unwrap();
    assert!(
        fs::read_to_string(dir.path().join(table["path"].as_str().unwrap()))
            .unwrap()
            .contains("藏狐")
    );
    let labels = || {
        let out = serval(&["xmp", "get", "good.jpg.xmp"], dir.path());
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()["labels"].clone()
    };
    assert_eq!(labels()["species"], serde_json::json!(["藏狐"]));
    let out = set_edits(
        dir.path(),
        &[serde_json::json!({"path":xmp,"expect":{"species":["藏狐"]},"set":{"rating":4}})],
    );
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["result"], "written");
    let after = labels();
    assert_eq!(after["rating"], 4);
    assert_eq!(after["species"], serde_json::json!(["藏狐"]));
}

#[test]
fn xmp_edits_leave_truncated_sidecars_intact() {
    let dir = tempfile::tempdir().unwrap();
    let xmp = dir.path().join("broken.jpg.xmp");
    let truncated = include_str!("../assets/dummy.xmp")
        .split("</rdf:Description>")
        .next()
        .unwrap();
    fs::write(&xmp, truncated).unwrap();
    let out = serval(&["xmp", "get", "broken.jpg.xmp"], dir.path());
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(state["message"].is_string() && state["labels"].is_null());
    let out = set_edits(
        dir.path(),
        &[serde_json::json!({"path":xmp,"set":{"rating":4}})],
    );
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["result"], "error");
    assert_eq!(fs::read(&xmp).unwrap(), truncated.as_bytes());
}

#[test]
fn mixed_read_status_tables_work_with_capture_and_xmp_writers() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::create_dir(dir.join("site")).unwrap();
    let good = dir.join("site/good.jpg.xmp");
    let failed = dir.join("site/failed.jpg.xmp");
    empty_xmp(&good);
    empty_xmp(&failed);
    let original = fs::read(&failed).unwrap();
    let mut csv =
        String::from("path,individual,datetime,species,rating,xmp_update_datetime,read_status\n");
    for _ in 0..102 {
        csv.push_str("site/failed.jpg.xmp,001,invalid,Ignored,3,invalid,failed\n");
    }
    csv.push_str("site/good.jpg.xmp,F01,2024-10-19 08:00:00,Fox,4,2024-10-19 10:00:00,succeeded\n");
    fs::write(
        dir.join("mixed.csv"),
        csv.replace("site/failed.jpg.xmp", failed.to_str().unwrap())
            .replace("site/good.jpg.xmp", good.to_str().unwrap()),
    )
    .unwrap();
    for args in [
        &["xmp", "update", "--datetime", "mixed.csv"][..],
        &[
            "capture",
            "mixed.csv",
            "--event",
            "--deployment-level",
            "1",
            "-o",
            "events",
        ],
        &["xmp", "write", "mixed.csv", "--fields", "rating"],
    ] {
        let out = serval(args, dir);
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let out = serval(&["xmp", "get", "site/good.jpg.xmp"], dir);
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["labels"]["datetime"], "2024-10-19 10:00:00");
    assert_eq!(state["labels"]["rating"], 4);
    assert_eq!(fs::read(failed).unwrap(), original);
    let events = fs::read_dir(dir.join("events"))
        .unwrap()
        .map(Result::unwrap)
        .find(|e| e.file_name().to_string_lossy().starts_with("events_"))
        .unwrap();
    let table = fs::read_to_string(events.path()).unwrap();
    assert!(table.contains("Fox") && !table.contains("Ignored"));
}

#[test]
fn observe_list_selects_deduplicates_and_reports_failed_paths() {
    let dir = tempfile::tempdir().unwrap();
    let media = dir.path().join("media");
    fs::create_dir(&media).unwrap();
    fs::write(
        media.join("cat,1.jpg.xmp"),
        include_bytes!("../assets/dummy.xmp"),
    )
    .unwrap();
    fs::write(
        media.join("unlisted.jpg.xmp"),
        include_bytes!("../assets/dummy.xmp"),
    )
    .unwrap();
    fs::write(
        media.join("list.csv"),
        "\u{feff}species,path\nFox,\"cat,1.jpg\"\n,\"cat,1.jpg.xmp\"\n,missing.jpg\n,ignore.mp4\n",
    )
    .unwrap();
    let out = serval(
        &[
            "observe",
            "--files-from",
            "media/list.csv",
            "-x",
            "--image",
            "--progress",
            "json",
            "-o",
            "out",
        ],
        dir.path(),
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let events = events(&out);
    assert!(events.iter().any(|e| e["serval"] == "file_error"
        && e["path"] == media.join("missing.jpg.xmp").to_str().unwrap()));
    assert!(
        events
            .iter()
            .any(|e| e["serval"] == "summary" && e["read"] == 1 && e["failed"] == 1)
    );
    let table = events
        .iter()
        .find_map(|e| {
            e["path"]
                .as_str()
                .filter(|p| e["serval"] == "output" && p.contains("tags_"))
        })
        .unwrap();
    let contents = fs::read_to_string(dir.path().join(table)).unwrap();
    assert!(
        contents
            .lines()
            .next()
            .unwrap()
            .ends_with(",read_status,read_error")
    );
    let rows: Vec<_> = contents.lines().skip(1).collect();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].contains("cat,1.jpg.xmp") && rows[0].ends_with(",succeeded,"));
    assert!(rows[1].contains("missing.jpg.xmp") && rows[1].contains(",failed,"));
    assert!(!rows[1].ends_with(",failed,"));
    let stats = events
        .iter()
        .find_map(|e| e["path"].as_str().filter(|p| p.contains("species_stats_")))
        .unwrap();
    let stats = fs::read_to_string(dir.path().join(stats)).unwrap();
    assert!(stats.lines().skip(1).all(|line| line.ends_with(",1")));
}

#[cfg(unix)]
#[test]
fn observe_reports_non_utf8_read_failures() {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir().unwrap();
    // A symlink loop reliably produces a read error even when running as root.
    let path = dir
        .path()
        .join(std::ffi::OsStr::from_bytes(b"bad-\xff.jpg.xmp"));
    std::os::unix::fs::symlink(&path, &path).unwrap();
    for mode in ["terminal", "json"] {
        let out = serval(
            &["observe", ".", "-x", "--progress", mode, "-o", mode],
            dir.path(),
        );
        assert!(out.status.success());
        if mode == "json" {
            assert!(events(&out).iter().any(
                |e| e["serval"] == "file_error" && e["path"] == path.to_string_lossy().as_ref()
            ));
        }
    }
}

#[test]
fn observe_on_a_missing_folder_is_an_error() {
    let tmp = tempfile::tempdir().unwrap();
    let output = serval(
        &["observe", "--progress", "json", "no-such-folder"],
        tmp.path(),
    );
    assert!(!output.status.success());
    assert!(events(&output).iter().any(|e| e["serval"] == "error"));
    assert!(
        !tmp.path().join("serval_output").exists(),
        "no empty tables are written"
    );
}

#[test]
fn extracts_whole_selected_events_with_sidecars_and_kept_folders() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::create_dir(dir.join("camera")).unwrap();
    for file in ["a.jpg", "b.jpg", "c.jpg"] {
        fs::write(dir.join("camera").join(file), file).unwrap();
        fs::write(dir.join("camera").join(format!("{file}.xmp")), "labels").unwrap();
    }
    let rows = "path,event_id,species\ncamera/a.jpg,1,Fox\ncamera/b.jpg,1,Cat\ncamera/a.jpg,2,Pika\ncamera/a.jpg,2,Pika\ncamera/c.jpg,3,Pika\ncamera/c.jpg,,Fox\n";
    fs::write(dir.join("events.csv"), rows).unwrap();
    let out = serval(
        &[
            "extract",
            "events.csv",
            "--unit",
            "event",
            "-f",
            "species",
            "-v",
            "Fox",
            "-v",
            "Pika",
            "--keep-dirs",
            "1",
            "-o",
            "out",
        ],
        dir,
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for path in [
        "event_1/camera/a.jpg",
        "event_1/camera/b.jpg",
        "event_2/camera/a.jpg",
    ] {
        assert!(dir.join("out").join(path).is_file());
        assert!(dir.join("out").join(format!("{path}.xmp")).is_file());
    }
    assert_eq!(
        fs::read_dir(dir.join("out"))
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().is_dir())
            .count(),
        3
    );
    assert_eq!(
        fs::read_dir(dir.join("out/event_2/camera"))
            .unwrap()
            .count(),
        2
    );
    let pika = serval(
        &[
            "extract",
            "events.csv",
            "--unit",
            "event",
            "-f",
            "species",
            "-v",
            "Pika",
            "--keep-dirs",
            "0",
            "-o",
            "pika",
        ],
        dir,
    );
    assert!(pika.status.success());
    assert!(dir.join("pika/event_2/a.jpg").is_file());
    assert!(!dir.join("pika/event_1").exists());
    let invalid = serval(
        &[
            "extract",
            "events.csv",
            "--unit",
            "event",
            "--use-subdir",
            "-f",
            "species",
            "-v",
            "Fox",
            "-o",
            "invalid",
        ],
        dir,
    );
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("--use-subdir"));
    assert!(!dir.join("invalid/event_1").exists());
    let by_id = serval(
        &[
            "extract",
            "events.csv",
            "--unit",
            "event",
            "-f",
            "event",
            "-v",
            "2",
            "-v",
            "3",
            "--keep-dirs",
            "0",
            "-o",
            "by_id",
        ],
        dir,
    );
    assert!(
        by_id.status.success(),
        "{}",
        String::from_utf8_lossy(&by_id.stderr)
    );
    assert!(dir.join("by_id/event_2/a.jpg").is_file());
    assert!(dir.join("by_id/event_3/c.jpg.xmp").is_file());
    assert!(!dir.join("by_id/event_1").exists());
}

#[test]
fn gps_is_opt_in_and_keeps_media_and_sidecar_sources_separate() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    // A JPEG comment segment with one coordinate on the equator.
    fs::write(
        dir.join("a.jpg"),
        b"\xff\xd8\xff\xfe\x00\x13lat=0; lon=-73.25\xff\xd9",
    )
    .unwrap();
    let table = |args: &[&str], prefix: &str| {
        let out = serval(args, dir);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        for event in events(&out)
            .iter()
            .filter(|event| event["serval"] == "output")
        {
            let path = Path::new(event["path"].as_str().unwrap());
            if path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(prefix)
            {
                let csv = fs::read_to_string(dir.join(path)).unwrap();
                if prefix == "tags_" {
                    let header = csv.lines().next().unwrap();
                    for name in ["latitude", "longitude"] {
                        assert_eq!(
                            header.split(',').any(|col| col == name),
                            args.contains(&"--gps")
                        );
                    }
                }
                return csv;
            }
        }
        panic!("missing output {prefix}");
    };
    let observe = |flags: &[&str]| {
        let mut args = vec!["observe", ".", "--progress", "json", "-o", "out"];
        args.extend_from_slice(flags);
        table(&args, "tags_")
    };
    let init = || {
        table(
            &["xmp", "init", ".", "--progress", "json", "-o", "out"],
            "xmp_init_",
        )
    };
    let expected = ",0.000000,-73.250000,";
    assert!(!observe(&[]).contains(expected));
    assert!(observe(&["--gps"]).contains(expected));
    assert!(init().contains(expected));
    assert!(observe(&["-x", "--gps"]).contains(expected));

    let sidecar = dir.join("a.jpg.xmp");
    let xml = fs::read_to_string(&sidecar).unwrap();
    assert!(xml.contains("<exif:GPSLongitude>"));
    let edited = xml
        .lines()
        .filter(|line| !line.contains("exif:GPS"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(&sidecar, &edited).unwrap();
    assert!(!observe(&["-x", "--gps"]).contains(expected));
    assert!(init().contains(expected));
    assert_eq!(fs::read_to_string(sidecar).unwrap(), edited);
}

#[test]
fn init_skips_existing_sidecars_unless_a_full_table_is_requested() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let media = dir.join("media");
    fs::create_dir(&media).unwrap();
    let jpeg = include_bytes!("fixtures/exif-midnight.jpg");
    fs::write(media.join("old.jpg"), jpeg).unwrap();
    fs::write(media.join("new.jpg"), jpeg).unwrap();
    let old = media.join("old.jpg.XMP");
    fs::write(&old, "truncated").unwrap();

    let quick = serval(&["xmp", "init", "media", "--progress", "json"], dir);
    assert!(quick.status.success());
    let log = events(&quick);
    let counts = log.iter().find(|e| e["serval"] == "summary").unwrap();
    assert_eq!(counts["created"], 1);
    assert_eq!(counts["existing"], 1);
    assert_eq!(counts["failed"], 0);
    assert!(!log.iter().any(|e| e["serval"] == "output"));
    assert!(!dir.join("serval_output/serval_init").exists());
    assert!(media.join("new.jpg.xmp").is_file());
    assert_eq!(fs::read_to_string(&old).unwrap(), "truncated");
    assert_eq!(fs::read_dir(&media).unwrap().count(), 4);

    let full = serval(
        &["xmp", "init", "media", "--info", "--progress", "json"],
        dir,
    );
    assert_eq!(full.status.code(), Some(1));
    let log = events(&full);
    assert!(log.iter().any(|e| e["serval"] == "file_error"));
    let output = log.iter().find(|e| e["serval"] == "output").unwrap();
    let table = fs::read_to_string(dir.join(output["path"].as_str().unwrap())).unwrap();
    assert_eq!(table.lines().count(), 3);
    // A case-insensitive filesystem may resolve the lowercase spelling first.
    let failed = table
        .lines()
        .find(|line| line.contains(",failed,"))
        .unwrap();
    let name = if media.join("old.jpg.xmp").exists() {
        "old.jpg.xmp"
    } else {
        "old.jpg.XMP"
    };
    assert!(failed.contains(name));
    assert!(table.contains(",existing,"));
}

#[test]
fn init_omits_placeholder_coordinates_from_new_sidecars() {
    let tmp = tempfile::tempdir().unwrap();
    // Embed a standard XMP packet in a JPEG APP1 segment.
    let packet = br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"><rdf:Description rdf:about="" xmlns:exif="http://ns.adobe.com/exif/1.0/" exif:GPSLatitude="0,0N" exif:GPSLongitude="0,0E"/></rdf:RDF>"#;
    let app1 = [b"http://ns.adobe.com/xap/1.0/\0".as_slice(), packet].concat();
    let size = ((app1.len() + 2) as u16).to_be_bytes();
    fs::write(
        tmp.path().join("zero.jpg"),
        [b"\xff\xd8\xff\xe1".as_slice(), &size, &app1, b"\xff\xd9"].concat(),
    )
    .unwrap();
    let out = serval(&["xmp", "init", "."], tmp.path());
    assert!(out.status.success());
    let sidecar = fs::read_to_string(tmp.path().join("zero.jpg.xmp")).unwrap();
    assert!(!sidecar.contains("GPSLatitude") && !sidecar.contains("GPSLongitude"));
}

#[test]
fn capture_separates_repeated_directories_unless_deployment_ids_link_them() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let run = |output: &str, ids: [&str; 4], extra: &[&str]| {
        let mut csv = String::from("path,datetime,species,deployment,deploymentID\n");
        for (index, id) in ids.into_iter().enumerate() {
            let quarter = index / 2 + 1;
            let camera = index % 2 + 1;
            let minute = index / 2 * 10;
            csv.push_str(&format!(
                "data/2025Q{quarter}/A00{camera}/DCIM/a.jpg,2026-01-01 10:{minute:02}:00,Fox,A00{camera},{id}\n"
            ));
        }
        fs::write(dir.join("tags.csv"), csv).unwrap();
        let mut args = vec![
            "capture",
            "tags.csv",
            "--event",
            "--progress",
            "json",
            "-o",
            output,
        ];
        args.extend_from_slice(extra);
        let out = serval(&args, dir);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let table = fs::read_to_string(dir.join(output).join("events_species_30m_LR.csv")).unwrap();
        let rows = table
            .lines()
            .skip(1)
            .map(|line| {
                let cells: Vec<_> = line.split(',').collect();
                format!("{}={}", cells[1], cells[4])
            })
            .collect::<Vec<_>>();
        (events(&out), rows)
    };

    let (log, rows) = run("inferred", [""; 4], &[]);
    assert_eq!(
        rows,
        [
            "2025Q1/A001=1",
            "2025Q1/A002=2",
            "2025Q2/A001=3",
            "2025Q2/A002=4"
        ]
    );
    let warning = log.iter().find(|e| e["serval"] == "warning").unwrap();
    let details = &warning["details"];
    assert_eq!(details["code"], "deployment_name_collision");
    assert_eq!(details["level"], 2);
    assert_eq!(details["collision_count"], 2);
    assert_eq!(
        details["collisions"][0]["examples"],
        serde_json::json!(["2025Q1/A001", "2025Q2/A001"])
    );

    let (log, rows) = run("linked", ["001", "002", "001", "002"], &[]);
    assert_eq!(rows, ["001=1", "001=1", "002=2", "002=2"]);
    assert!(log.iter().all(|e| e["serval"] != "warning"));

    let (log, rows) = run(
        "partial",
        ["001", "  ", "001", ""],
        &["--deployment-level", "2"],
    );
    assert!(log.iter().any(|e| {
        e["serval"] == "warning"
            && e["message"]
                .as_str()
                .unwrap()
                .contains("Ignoring --deployment-level 2")
    }));
    assert_eq!(rows.iter().filter(|r| r.ends_with('=')).count(), 2);
}

#[test]
fn capture_uses_the_selected_level_even_if_the_first_paths_are_too_shallow() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::write(
        dir.join("tags.csv"),
        "path,datetime,species\n\
        orphan.jpg,2026-01-01 10:00:00,Fox\n\
        data/A001/b.jpg,2026-01-01 10:01:00,Fox\n\
        data/Q1/A001/c.jpg,2026-01-01 10:02:00,Fox\n",
    )
    .unwrap();
    let out = serval(
        &[
            "capture",
            "tags.csv",
            "--deployment-level",
            "2",
            "--event",
            "-o",
            "out",
        ],
        dir,
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let csv = fs::read_to_string(dir.join("out/events_species_30m_LR.csv")).unwrap();
    assert!(csv.contains("orphan.jpg,,2026-01-01 10:00:00,Fox,\n"));
    assert!(csv.contains("data/A001/b.jpg,,2026-01-01 10:01:00,Fox,\n"));
    assert!(csv.contains("data/Q1/A001/c.jpg,A001,2026-01-01 10:02:00,Fox,1"));
}

#[test]
fn mixed_camtrap_levels_keep_event_rows_without_restarting_the_media_timer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("obs.csv"),
        "observationID,deploymentID,eventStart,observationLevel,scientificName\n\
        a,D,2026-01-01T09:50:00Z,media,Fox\n\
        b,D,2026-01-01T10:10:00Z,event,Fox\n\
        c,D,2026-01-01T10:30:00Z,media,Fox\n\
        d,D,2026-01-01T10:40:00Z,media,NA\n\
        e,D,,event,Fox\n\
        f,D,2026-01-01T10:20:00Z,,Fox\n",
    )
    .unwrap();
    for output in ["counts", "events"] {
        let mut args = vec![
            "capture",
            "obs.csv",
            "--camtrap-dp",
            "--progress",
            "json",
            "-o",
            output,
        ];
        if output == "events" {
            args.extend(["--event", "--no-exclude"]);
        }
        let out = serval(&args, root);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let read = |table: &str| {
            fs::read_to_string(
                root.join(output)
                    .join(format!("{table}_species_30m_LR.csv")),
            )
            .unwrap()
        };
        assert_eq!(
            read("count_all").lines().skip(1).collect::<Vec<_>>(),
            ["Fox,2"]
        );
        let log = events(&out);
        let warning = log.iter().find(|e| e["serval"] == "warning").unwrap();
        assert_eq!(
            warning["details"]["code"],
            "camtrap_mixed_observation_levels"
        );
        assert_eq!(warning["details"]["skipped_event_rows"], 2);
        assert_eq!(warning["details"]["skipped_rows"], 3);
        if output == "events" {
            assert_eq!(
                read("events").lines().skip(1).collect::<Vec<_>>(),
                [
                    "e,D,,Fox,",
                    "a,D,2026-01-01 09:50:00,Fox,1",
                    "b,D,2026-01-01 10:10:00,Fox,",
                    "f,D,2026-01-01 10:20:00,Fox,",
                    "c,D,2026-01-01 10:30:00,Fox,2",
                    "d,D,2026-01-01 10:40:00,NA,",
                ]
            );
        }
    }
}

#[test]
fn event_only_camtrap_keeps_missing_ids_but_does_not_count_them() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("obs.csv"),
        "observationID,deploymentID,eventStart,observationLevel,scientificName\n\
        001,D,2026-01-01T09:00:00Z,event,Fox\n\
        NA,D,2026-01-01T10:00:00Z,event,Fox\n\
        b,   ,2026-01-01T11:00:00Z,event,Fox\n\
        c,nan,2026-01-01T12:00:00Z,event,Fox\n",
    )
    .unwrap();
    let out = serval(
        &[
            "capture",
            "obs.csv",
            "--camtrap-dp",
            "--event",
            "--no-exclude",
            "--progress",
            "json",
            "-o",
            "out",
        ],
        root,
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !events(&out)
            .iter()
            .any(|e| e["details"]["code"] == "camtrap_mixed_observation_levels")
    );
    let table = fs::read_to_string(root.join("out/events_species_30m_LR.csv")).unwrap();
    assert!(table.contains("001,D,2026-01-01 09:00:00,Fox,1"));
    for prefix in ["NA,D,", "b,   ,", "c,nan,"] {
        assert!(
            table
                .lines()
                .any(|row| row.starts_with(prefix) && row.ends_with(',')),
            "{table}"
        );
    }
}

#[test]
fn backup_restore_is_lossless_reversible_and_scoped_to_one_batch() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let run = |args: &[&str]| {
        serval(
            &[&["xmp", "backup"][..], args, &["--progress", "json"]].concat(),
            dir,
        )
    };
    let inventory = || {
        events(&run(&["list", "."]))
            .into_iter()
            .find(|event| event["serval"] == "backup_inventory")
            .unwrap()
    };
    let old = "20261201_123456_1";
    let bytes: Vec<_> = std::iter::once(0xfeffu16)
        .chain(include_str!("../assets/dummy.xmp").encode_utf16())
        .flat_map(u16::to_le_bytes)
        .collect();
    let originals = ["a.jpg.xmp", "b.MP4.XMP"];
    for name in originals {
        empty_xmp(&dir.join(name));
        fs::write(dir.join(format!("{name}.{old}.backup")), &bytes).unwrap();
    }
    let current = fs::read(dir.join(originals[0])).unwrap();
    let restore = |id| run(&["restore", ".", "--batch", id, "--apply"]);
    let preview = inventory();
    assert!(run(&["restore", ".", "--batch", old]).status.success());
    assert!(!run(&["restore", ".", "--apply"]).status.success());
    assert!(restore(old).status.success());
    assert!(restore(old).status.success());
    let after = inventory();
    let batches = after["batches"].as_array().unwrap();
    assert_eq!(batches.len(), 2);
    let undo = batches.iter().find(|b| b["id"] != old).unwrap();
    assert_eq!(undo["count"], 2);
    assert!(
        !run(&[
            "clean",
            ".",
            "--apply",
            "--snapshot",
            preview["snapshot"].as_str().unwrap()
        ])
        .status
        .success()
    );
    assert!(
        run(&["clean", ".", "--batch", old, "--apply"])
            .status
            .success()
    );
    for name in originals {
        assert_eq!(fs::read(dir.join(name)).unwrap(), bytes);
        assert!(!dir.join(format!("{name}.{old}.backup")).exists());
    }
    assert!(restore(undo["id"].as_str().unwrap()).status.success());
    assert_eq!(fs::read(dir.join(originals[0])).unwrap(), current);
}

#[test]
fn backup_cleanup_ignores_lookalikes_and_restore_rejects_invalid_xml() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let sidecar = dir.join("fox.jpg.xmp");
    empty_xmp(&sidecar);
    let original = fs::read(&sidecar).unwrap();
    let damaged = dir.join("fox.jpg.xmp.20261220_142030.backup");
    fs::write(&damaged, "broken").unwrap();
    let unrelated = [
        "fox.jpg.xmp.20261320_142030.backup",
        "fox.jpg.xmp.mine.backup",
        "report.20261220_142030.backup",
        "fox.jpg.xmp.20261220_142030.temp.backup",
    ];
    for name in unrelated {
        fs::write(dir.join(name), "keep").unwrap();
    }
    let out = serval(
        &[
            "xmp",
            "backup",
            "restore",
            ".",
            "--batch",
            "20261220_142030",
            "--apply",
        ],
        dir,
    );
    assert!(!out.status.success());
    assert_eq!(fs::read(&sidecar).unwrap(), original);
    assert!(
        serval(&["xmp", "backup", "clean", "."], dir)
            .status
            .success()
    );
    assert!(damaged.is_file());
    assert!(
        serval(&["xmp", "backup", "clean", ".", "--apply"], dir)
            .status
            .success()
    );
    assert!(!damaged.exists());
    assert!(unrelated.iter().all(|name| dir.join(name).is_file()));
    assert_eq!(fs::read(sidecar).unwrap(), original);
}
