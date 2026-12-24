//! `api.tsv`: one line for each public item of the crates. docs/architecture.md explains it.

use crate::{Metadata, output};
use public_api::tokens::Token;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::Path;
use std::process::{Command, ExitCode};

const FILE: &str = "api.tsv";
const HEADER: &str = "crate\tpath\tkind\tname\tsignature\tos\n";

/// What `public-api` reads. The toolchain writes one version and names it in the JSON.
const FORMAT: u64 = 61;

/// Only its items depend on the system, so it is read for each of these, whatever this machine is.
const PLATFORM: &str = "byok-platform";
const SYSTEMS: [(&str, &str); 3] = [
    ("linux", "x86_64-unknown-linux-gnu"),
    ("macos", "aarch64-apple-darwin"),
    ("windows", "x86_64-pc-windows-msvc"),
];

/// An item with `#[doc(hidden)]` is public too, and rustdoc leaves it out unless it is told.
const FLAGS: [&str; 4] = [
    "-Zunstable-options",
    "--output-format=json",
    "--document-hidden-items",
    "--cap-lints=allow",
];

/// Names the real rustdoc when cargo runs this program in its place.
pub const RUSTDOC: &str = "XTASK_RUSTDOC";

/// The JSON of rustdoc is unstable, and this variable opens it on the pinned toolchain. Only rustdoc
/// may see it: the build scripts of dependencies look at it too, and then build something else.
pub fn rustdoc(program: &OsStr) -> ExitCode {
    let status = Command::new(program)
        .args(std::env::args_os().skip(1))
        .env("RUSTC_BOOTSTRAP", "1")
        .status();
    match status {
        Ok(status) if status.success() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("rustdoc did not start: {error}");
            ExitCode::FAILURE
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    path: String,
    kind: String,
    signature: String,
}

impl Row {
    fn line(&self, package: &str, systems: &str) -> String {
        let Self {
            path,
            kind,
            signature,
        } = self;
        let name = path.rsplit("::").next().unwrap_or(path);
        format!("{package}\t{path}\t{kind}\t{name}\t{signature}\t{systems}\n")
    }
}

/// The path of the item that these tokens declare, without the generics.
fn path(tokens: &[&Token]) -> String {
    let declared = tokens.iter().skip_while(|token| {
        matches!(
            token,
            Token::Annotation(_) | Token::Qualifier(_) | Token::Kind(_) | Token::Whitespace
        )
    });
    let mut path = String::new();
    let mut depth = 0;
    for token in declared {
        match (token.text(), depth) {
            ("<", _) => depth += 1,
            (">", _) => depth -= 1,
            (_, 1..) => {}
            ("::", _) => path.push_str("::"),
            (text, _) if path.is_empty() || path.ends_with("::") => path.push_str(text),
            _ => break,
        }
    }
    path
}

/// The public items in one JSON file of rustdoc. An `impl` has no name and gets no row. Neither do
/// the members of one with a trait, because the trait has them.
fn rows(file: &Path) -> Result<BTreeSet<Row>, String> {
    let at = |error: String| format!("{}: {error}", file.display());
    let json = std::fs::read_to_string(file).map_err(|error| at(error.to_string()))?;
    let json: Value = serde_json::from_str(&json).map_err(|error| at(error.to_string()))?;
    if json["format_version"] != FORMAT {
        let found = &json["format_version"];
        return Err(format!(
            "the toolchain writes format {found} of the rustdoc JSON, and xtask reads {FORMAT}: \
             change public-api and FORMAT together with rust-toolchain.toml"
        ));
    }
    let api = public_api::Builder::from_rustdoc_json(file)
        .omit_blanket_impls(true)
        .omit_auto_trait_impls(true)
        .omit_auto_derived_impls(true)
        .build()
        .map_err(|error| at(error.to_string()))?;
    // It leaves out what it cannot find. That is well for a trait of another crate, or for an item
    // of one, which stays a `use`.
    for id in api.missing_item_ids() {
        if json["paths"][id.to_string()]["crate_id"].as_u64() < Some(1) {
            return Err(at(format!("the item {id} is missing")));
        }
    }

    let inner = |id: u32| &json["index"][id.to_string()]["inner"];
    let mut items = Vec::new();
    let mut paths = BTreeMap::<u64, Vec<String>>::new();
    for item in api.items() {
        let id = item.id().0;
        let kinds = inner(id).as_object();
        let kind = kinds.and_then(|kinds| kinds.keys().next());
        let kind = kind.ok_or_else(|| at(format!("`{item}` has no kind")))?;
        let parent = item.parent_id().map_or(&Value::Null, |id| inner(id.0));
        if kind == "impl" || !parent["impl"]["trait"].is_null() {
            continue;
        }
        let path = path(&item.tokens().collect::<Vec<_>>());
        let is_name = |part: &str| {
            let part = part.strip_prefix("r#").unwrap_or(part);
            !part.is_empty() && part.chars().all(|c| c.is_alphanumeric() || c == '_')
        };
        // A `pub use` of everything in another crate ends here: nothing says what it exports.
        if !path.split("::").all(is_name) {
            return Err(at(format!("`{item}` has no path")));
        }
        paths.entry(id.into()).or_default().push(path.clone());
        items.push((item, kind.as_str(), parent, path));
    }

    let mut rows = BTreeSet::new();
    for (item, kind, parent, path) in items {
        let kind = match kind {
            "function" if !parent["impl"].is_null() || !parent["trait"].is_null() => "method",
            "struct_field" => "field",
            kind => kind,
        };
        // The item of another crate has its rows there.
        let signature = match inner(item.id().0)["use"]["source"].as_str() {
            Some(source) => format!("pub use {source}"),
            None => item.to_string(),
        };
        // `public-api` names one path of a type for what its `impl` holds, and a type can have more.
        let owner = parent["impl"]["for"]["resolved_path"]["id"].as_u64();
        let owners = owner.and_then(|id| paths.get(&id));
        let paths = match (owners, path.rsplit_once("::")) {
            (Some(owners), Some((_, name))) => {
                owners.iter().map(|o| format!("{o}::{name}")).collect()
            }
            _ => vec![path],
        };
        rows.extend(paths.into_iter().map(|path| Row {
            path,
            kind: kind.into(),
            signature: signature.clone(),
        }));
    }
    Ok(rows)
}

fn document(arguments: &[&str]) -> Result<(), String> {
    let mut cargo = Command::new(env!("CARGO"));
    let this = std::env::current_exe().map_err(|error| error.to_string())?;
    cargo
        .env("RUSTDOC", this)
        .env(RUSTDOC, real_rustdoc())
        .env("RUSTDOCFLAGS", FLAGS.join(" "));
    let common = [
        "doc",
        "--quiet",
        "--locked",
        "--no-deps",
        "--lib",
        "--all-features",
    ];
    output(cargo, &[&common, arguments].concat()).map(drop)
}

fn real_rustdoc() -> std::path::PathBuf {
    let name = format!("rustdoc{}", std::env::consts::EXE_SUFFIX);
    Path::new(env!("CARGO")).with_file_name(name)
}

fn generate(metadata: &Metadata) -> Result<String, String> {
    document(&["--workspace", "--exclude", "xtask", "--exclude", PLATFORM])?;
    let targets = SYSTEMS.map(|(_, target)| ["--target", target]).concat();
    document(&[&["--package", PLATFORM], &targets[..]].concat())?;

    let read = |directory: &str, package: &str| {
        let file = format!("{}.json", package.replace('-', "_"));
        rows(&metadata.target_directory.join(directory).join(file))
    };
    let mut lines = BTreeSet::new();
    for package in metadata.packages.iter().map(|package| &package.name) {
        if package == "xtask" {
            continue;
        }
        if package != PLATFORM {
            let rows = read("doc", package)?;
            lines.extend(rows.iter().map(|row| row.line(package, "all")));
            continue;
        }
        let mut systems = BTreeMap::<Row, Vec<&str>>::new();
        for (system, target) in SYSTEMS {
            for row in read(&format!("{target}/doc"), package)? {
                systems.entry(row).or_default().push(system);
            }
        }
        lines.extend(systems.iter().map(|(row, systems)| {
            let on_all = systems.len() == SYSTEMS.len();
            let systems = if on_all { "all" } else { &systems.join(",") };
            row.line(package, systems)
        }));
    }
    Ok(HEADER.to_owned() + &String::from_iter(lines))
}

pub fn write(metadata: &Metadata) -> Result<(), String> {
    std::fs::write(FILE, generate(metadata)?).map_err(|error| format!("{FILE}: {error}"))
}

fn differences(written: &str, current: &str) -> Vec<String> {
    let [written, current] = [written, current].map(|text| text.lines().collect::<BTreeSet<_>>());
    let gone = written.difference(&current).map(|line| format!("- {line}"));
    let new = current.difference(&written).map(|line| format!("+ {line}"));
    gone.chain(new).collect()
}

pub fn check(metadata: &Metadata) -> Result<(), String> {
    let written = std::fs::read_to_string(FILE).map_err(|error| format!("{FILE}: {error}"))?;
    let current = generate(metadata)?;
    if written == current {
        return Ok(());
    }
    let differences = differences(&written, &current).join("\n");
    Err(format!(
        "{FILE} does not match the code. Run `cargo xtask api`.\n{differences}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows_of(source: &str) -> Result<BTreeSet<Row>, String> {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("sample.rs");
        std::fs::write(&file, source).unwrap();
        let status = Command::new(real_rustdoc())
            .env("RUSTC_BOOTSTRAP", "1")
            .args(FLAGS)
            .args(["--edition=2024", "--crate-type=lib", "--out-dir"])
            .arg(directory.path())
            .arg(&file)
            .status();
        assert!(status.unwrap().success());
        rows(&directory.path().join("sample.json"))
    }

    #[test]
    fn each_public_item_has_a_row_at_each_of_its_paths() {
        let rows = rows_of(
            r"
            macro_rules! id { ($name:ident) => { pub struct $name(pub String); } }
            mod hidden {
                id!(Id);
                pub enum Shape { Dot, Line { length: u32 } }
                pub(crate) fn internal() {}
            }
            pub use hidden::*;
            pub use std::path::Path as Place;
            pub mod pairs {
                pub struct Pair<T> { pub left: T, right: T }
                impl<T> Pair<T> {
                    pub const SIDES: u8 = 2;
                    pub fn right(&self) -> &T { &self.right }
                    fn both(&self) {}
                }
            }
            pub use pairs::Pair;
            #[doc(hidden)]
            pub fn undocumented() {}
            pub trait Draw {
                type Error;
                fn draw(&self) -> Result<(), Self::Error>;
                fn again(&self) {}
            }
            impl Draw for Id {
                type Error = u8;
                fn draw(&self) -> Result<(), u8> { hidden::internal(); Ok(()) }
            }
            ",
        );
        let rows = rows.unwrap();
        let found: Vec<_> = rows
            .iter()
            .map(|row| format!("{} {}", row.kind, row.path))
            .collect();
        assert_eq!(
            found,
            [
                "module sample",
                "trait sample::Draw",
                "assoc_type sample::Draw::Error",
                "method sample::Draw::again",
                "method sample::Draw::draw",
                "struct sample::Id",
                "struct sample::Pair",
                "assoc_const sample::Pair::SIDES",
                "field sample::Pair::left",
                "method sample::Pair::right",
                "use sample::Place",
                "enum sample::Shape",
                "variant sample::Shape::Dot",
                "variant sample::Shape::Line",
                "field sample::Shape::Line::length",
                "module sample::pairs",
                "struct sample::pairs::Pair",
                "assoc_const sample::pairs::Pair::SIDES",
                "field sample::pairs::Pair::left",
                "method sample::pairs::Pair::right",
                "function sample::undocumented",
            ]
        );
    }

    #[test]
    fn what_cannot_be_listed_is_an_error() {
        let error = rows_of("pub use std::path::*;").unwrap_err();
        assert!(error.contains("has no path"), "{error}");
    }
}
