//! Repository checks. Run `cargo xtask arch`, and `cargo xtask api` after a change of a public item.

mod api;

use serde::Deserialize;
use std::collections::BTreeMap;
use std::process::{Command, ExitCode};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Architecture {
    crates: BTreeMap<String, Rule>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    status: Status,
    owns: String,
    milestone: Option<String>,
    internal: Vec<String>,
    external: Option<Vec<String>>,
    #[serde(default)]
    wasm: bool,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Active,
    Planned,
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
    target_directory: std::path::PathBuf,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    manifest_path: std::path::PathBuf,
    dependencies: Vec<Dependency>,
    features: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    kind: Option<String>,
}

fn violations(architecture: &Architecture, metadata: &Metadata) -> Vec<String> {
    let mut found = Vec::new();
    let packages: BTreeMap<_, _> = metadata
        .packages
        .iter()
        .filter(|package| package.name != "xtask")
        .map(|package| (package.name.as_str(), package))
        .collect();

    for (name, rule) in &architecture.crates {
        if rule.owns.trim().is_empty() {
            found.push(format!("{name} does not say what it owns"));
        }
        match (rule.status, packages.contains_key(name.as_str())) {
            (Status::Active, false) => found.push(format!("{name} is active but does not exist")),
            (Status::Planned, true) => found.push(format!("{name} exists but is still planned")),
            (Status::Planned, false) if rule.milestone.is_none() => {
                found.push(format!("{name} is planned without a milestone"));
            }
            (Status::Active, true) | (Status::Planned, false) => {}
        }
        for dependency in &rule.internal {
            if !architecture.crates.contains_key(dependency) {
                found.push(format!("{name} allows the unknown crate {dependency}"));
            }
        }
    }

    for (name, package) in packages {
        let Some(rule) = architecture.crates.get(name) else {
            found.push(format!("{name} is not in architecture.toml"));
            continue;
        };
        // ADR-0004: the built-in agent runs as its own executable. Cargo reports the name of the
        // package here even when the dependency is renamed.
        for dependency in &package.dependencies {
            if dependency.name == "pi-runtime" || dependency.name.starts_with("rpi-") {
                found.push(format!("{name} must not link {}", dependency.name));
            }
        }
        for dependency in package.dependencies.iter().filter(|d| d.kind.is_none()) {
            let dependency = dependency.name.as_str();
            let allowed = if architecture.crates.contains_key(dependency) {
                rule.internal.iter().any(|allowed| allowed == dependency)
            } else {
                rule.external
                    .as_ref()
                    .is_none_or(|external| external.iter().any(|allowed| allowed == dependency))
            };
            if !allowed {
                found.push(format!("{name} must not depend on {dependency}"));
            }
        }
    }
    found
}

/// Only the lints of the workspace forbid `unsafe`, and a crate has to ask for them.
fn inherits_lints(manifest: &str) -> Result<bool, toml::de::Error> {
    #[derive(Deserialize)]
    struct Manifest {
        lints: Option<Lints>,
    }
    #[derive(Deserialize)]
    struct Lints {
        #[serde(default)]
        workspace: bool,
    }
    let manifest: Manifest = toml::from_str(manifest)?;
    Ok(manifest.lints.is_some_and(|lints| lints.workspace))
}

fn run(arguments: &[&str]) -> Result<Vec<u8>, String> {
    output(Command::new(env!("CARGO")), arguments)
}

fn output(mut cargo: Command, arguments: &[&str]) -> Result<Vec<u8>, String> {
    let output = cargo
        .args(arguments)
        .stderr(std::process::Stdio::inherit())
        .output()
        .map_err(|error| format!("cargo did not start: {error}"))?;
    if output.status.success() {
        Ok(output.stdout)
    } else {
        Err(format!("cargo {} failed", arguments.join(" ")))
    }
}

fn metadata() -> Result<Metadata, String> {
    let metadata = run(&["metadata", "--no-deps", "--format-version", "1", "--locked"])?;
    serde_json::from_slice(&metadata).map_err(|error| error.to_string())
}

fn arch() -> Result<(), String> {
    let text = std::fs::read_to_string("architecture.toml").map_err(|error| error.to_string())?;
    let architecture: Architecture = toml::from_str(&text).map_err(|error| error.to_string())?;
    let metadata = metadata()?;

    let mut found = violations(&architecture, &metadata);
    // `byok-platform` holds the unsafe code and names its lints itself.
    for package in metadata
        .packages
        .iter()
        .filter(|p| p.name != "byok-platform")
    {
        let manifest = std::fs::read_to_string(&package.manifest_path);
        let manifest = manifest.map_err(|error| error.to_string())?;
        if !inherits_lints(&manifest).map_err(|error| error.to_string())? {
            found.push(format!(
                "{} does not use the lints of the workspace",
                package.name
            ));
        }
    }
    if !found.is_empty() {
        return Err(found.join("\n"));
    }
    for (name, _) in architecture
        .crates
        .iter()
        .filter(|(_, rule)| rule.wasm && rule.status == Status::Active)
    {
        run(&[
            "check",
            "--quiet",
            "--locked",
            "--package",
            name,
            "--target",
            "wasm32-unknown-unknown",
        ])?;
    }
    api::check(&metadata)
}

fn main() -> ExitCode {
    if let Some(rustdoc) = std::env::var_os(api::RUSTDOC) {
        return api::rustdoc(&rustdoc);
    }
    let command = std::env::args().nth(1);
    let result = match command.as_deref() {
        Some("arch") => arch(),
        Some("api") => metadata().and_then(|metadata| api::write(&metadata)),
        _ => Err("usage: cargo xtask arch | api".into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(status: Status, internal: &[&str], external: Option<&[&str]>) -> Rule {
        Rule {
            status,
            owns: "something".into(),
            milestone: Some("M1".into()),
            internal: internal.iter().map(ToString::to_string).collect(),
            external: external.map(|names| names.iter().map(ToString::to_string).collect()),
            wasm: false,
        }
    }

    fn package(name: &str, dependencies: &[(&str, Option<&str>)]) -> Package {
        Package {
            name: name.into(),
            manifest_path: "Cargo.toml".into(),
            dependencies: dependencies
                .iter()
                .map(|(name, kind)| Dependency {
                    name: (*name).into(),
                    kind: kind.map(Into::into),
                })
                .collect(),
            features: BTreeMap::new(),
        }
    }

    #[test]
    fn a_crate_without_the_lints_of_the_workspace_is_found() {
        assert!(inherits_lints("[lints]\nworkspace = true").unwrap());
        assert!(!inherits_lints("[lints.rust]\nunsafe_code = \"allow\"").unwrap());
        assert!(!inherits_lints("[package]\nname = \"a\"").unwrap());
    }

    #[test]
    fn each_kind_of_drift_is_reported() {
        let architecture = Architecture {
            crates: BTreeMap::from([
                ("kernel".into(), rule(Status::Active, &[], Some(&["serde"]))),
                ("device".into(), rule(Status::Active, &["kernel"], None)),
                ("host".into(), rule(Status::Planned, &["kernel"], None)),
            ]),
        };
        let clean = Metadata {
            packages: vec![
                package("kernel", &[("serde", None), ("tokio", Some("dev"))]),
                package("device", &[("kernel", None), ("tokio", None)]),
                package("xtask", &[("toml", None)]),
            ],
            target_directory: "target".into(),
        };
        assert_eq!(violations(&architecture, &clean), Vec::<String>::new());

        let mut architecture = architecture;
        architecture
            .crates
            .insert("worker".into(), rule(Status::Active, &[], None));
        let drifted = Metadata {
            packages: vec![
                package("kernel", &[("tokio", None), ("device", None)]),
                package("host", &[]),
                package("extra", &[]),
                package(
                    "worker",
                    &[("rpi-example", Some("dev")), ("pi-runtime", None)],
                ),
            ],
            target_directory: "target".into(),
        };
        assert_eq!(
            violations(&architecture, &drifted),
            [
                "device is active but does not exist",
                "host exists but is still planned",
                "extra is not in architecture.toml",
                "kernel must not depend on tokio",
                "kernel must not depend on device",
                "worker must not link rpi-example",
                "worker must not link pi-runtime",
            ]
        );
    }
}
