//! What a person or an installer decides once for this device. An option of the command wins over it.
//!
//! It holds no secret: whoever backs up or shows a config file does not expect one there.

use crate::failure::{Exit, Failure};
use byok_device::http::Client;
use serde::Deserialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) struct Config {
    pub root: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub host: Option<String>,
    pub product: Option<String>,
    pub agents: Option<Vec<Agent>>,
    /// The agents do what they would otherwise ask the user about. Whoever writes it for a person has
    /// asked that person. It holds from the next start of byok.
    #[serde(default)]
    pub run_without_asking: bool,
    /// Names of variables that a service takes from the shell of the user for the agents.
    #[serde(default)]
    pub environment: Vec<String>,
}

/// An agent that may take tasks.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Agent {
    pub id: String,
    /// When it is not the one that the user installed.
    pub program: Option<PathBuf>,
}

impl FromStr for Agent {
    type Err = std::io::Error;

    fn from_str(named: &str) -> Result<Self, Self::Err> {
        let (id, program) = match named.split_once('=') {
            Some((id, program)) => (id, Some(std::path::absolute(program)?)),
            None => (named, None),
        };
        let id = id.to_owned();
        Ok(Self { id, program })
    }
}

impl Config {
    pub fn read(path: &Path) -> Result<Self, Failure> {
        let wrong = |why: String| {
            let why = format!("the config file {}: {why}", path.display());
            Failure::new(Exit::Usage, why)
        };
        let text = fs::read_to_string(path).map_err(|error| wrong(error.to_string()))?;
        let config: Self = toml::from_str(&text).map_err(|error| {
            let start = error.span().map_or(0, |span| span.start);
            let line = text[..start].matches('\n').count() + 1;
            // It quotes a value of the wrong type, and somebody may have put a secret there.
            let why = match error.message() {
                quoted if quoted.contains('"') => "a value has the wrong type",
                message => message,
            };
            wrong(format!("line {line}: {why}"))
        })?;
        let programs = config.agents.iter().flatten();
        let programs = programs.filter_map(|agent| agent.program.as_ref());
        let mut paths = config.root.iter().chain(&config.key_file).chain(programs);
        // A service manager starts byok in another directory than a person does.
        if let Some(relative) = paths.find(|path| !path.is_absolute()) {
            let why = format!("{} is not an absolute path", relative.display());
            return Err(wrong(why));
        }
        // Whoever writes a value here gets no line that repeats it.
        if config.environment.iter().any(|name| name.contains('=')) {
            return Err(wrong("`environment` takes names without a value".into()));
        }
        if config.agents.as_ref().is_some_and(Vec::is_empty) {
            return Err(wrong("`agents` names none".into()));
        }
        Ok(config)
    }

    /// Refuses a pairing that is not the one that the file is for.
    pub fn check(&self, origin: &str, product: &str) -> Result<(), Failure> {
        let other = |here: &str, there: &str| {
            let why =
                format!("this device is paired with {here}, and the config file says {there}");
            Err(Failure::new(Exit::NotPaired, why))
        };
        if let Some(host) = &self.host {
            let host = Client::new(host).map_err(|error| Failure::new(Exit::Usage, error))?;
            if host.origin() != origin {
                return other(origin, &host.origin());
            }
        }
        match &self.product {
            Some(named) if named != product => {
                other(&format!("product {product}"), &format!("product {named}"))
            }
            Some(_) | None => Ok(()),
        }
    }
}
