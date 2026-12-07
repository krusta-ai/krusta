//! `krusta new`: a project from an embedded template.

use std::fs;
use std::path::{Path, PathBuf};

use krusta_core::app::{AppConfig, ProjectPath};
use krusta_core::{Error, Result};

use crate::args::{KrustaSource, NewArgs, Template};

/// Git repository used with `--krusta-git`.
const KRUSTA_GIT: &str = "https://github.com/krusta-ai/krusta";

/// The `krusta` release this CLI belongs to, the default dependency of a new project.
const KRUSTA_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Files every template shares: (path in the project, contents).
const COMMON: [(&str, &str); 4] = [
    (
        "Cargo.toml",
        include_str!("../templates/common/Cargo.toml.tmpl"),
    ),
    (
        "krusta.json",
        include_str!("../templates/common/krusta.json.tmpl"),
    ),
    (
        "README.md",
        include_str!("../templates/common/README.md.tmpl"),
    ),
    (".gitignore", include_str!("../templates/common/gitignore")),
];

/// What makes a template different: its code, its instructions, its features.
struct Variant {
    main_rs: &'static str,
    instructions: &'static str,
    features: &'static [&'static str],
    description: &'static str,
}

fn variant(template: Template) -> Variant {
    match template {
        Template::Basic => Variant {
            main_rs: include_str!("../templates/basic/main.rs.tmpl"),
            instructions: include_str!("../templates/basic/assistant.md"),
            features: &["server", "studio", "rig"],
            description: "A helpful assistant.",
        },
        Template::Mcp => Variant {
            main_rs: include_str!("../templates/mcp/main.rs.tmpl"),
            instructions: include_str!("../templates/mcp/assistant.md"),
            features: &["server", "studio", "rig", "mcp"],
            description: "An assistant with the tools of an MCP server.",
        },
        Template::Daytona => Variant {
            main_rs: include_str!("../templates/daytona/main.rs.tmpl"),
            instructions: include_str!("../templates/daytona/assistant.md"),
            features: &["server", "studio", "rig", "daytona", "sandbox"],
            description: "An assistant that runs code in a Daytona sandbox.",
        },
    }
}

/// Package names a project cannot take: the crates every template depends on (a package
/// cannot depend on a crate with its own name).
const RESERVED_NAMES: [&str; 2] = ["krusta", "tokio"];

/// Names Cargo refuses as binary target names, because they clash with folders of its
/// build directory. The app name is also the name of its binary.
const CARGO_FORBIDDEN_BIN_NAMES: [&str; 4] = ["build", "deps", "examples", "incremental"];

/// Runs `krusta new` in `cwd` and returns the project directory.
pub(crate) fn run(args: &NewArgs, cwd: &Path) -> Result<PathBuf> {
    if RESERVED_NAMES.contains(&args.name.as_str()) {
        return Err(Error::invalid_input(format!(
            "{:?} is the name of a dependency of the project; choose another name",
            args.name.as_str()
        )));
    }
    if CARGO_FORBIDDEN_BIN_NAMES.contains(&args.name.as_str()) {
        return Err(Error::invalid_input(format!(
            "{:?} cannot be the name of the app's binary: Cargo forbids it; choose another name",
            args.name.as_str()
        )));
    }
    let files = render_files(args)?;
    let dir = cwd.join(args.name.as_str());
    // `create_dir` (not `_all`) fails if the directory exists: never write into someone's
    // existing directory.
    fs::create_dir(&dir).map_err(|err| {
        if err.kind() == std::io::ErrorKind::AlreadyExists {
            Error::conflict(format!("{} already exists", dir.display()))
        } else {
            crate::io_error("cannot create the project directory")(err)
        }
    })?;
    let written = files
        .iter()
        .try_for_each(|(path, contents)| write_file(&dir, path, contents));
    if let Err(err) = written {
        // We created the directory a moment ago and it holds only our files.
        let _ = fs::remove_dir_all(&dir);
        return Err(err);
    }
    Ok(dir)
}

/// Every file of the project, rendered. Checks the result before anything is written: the
/// generated `krusta.json` must load.
fn render_files(args: &NewArgs) -> Result<Vec<(ProjectPath, String)>> {
    let variant = variant(args.template);
    let source = krusta_source(&args.krusta)?;
    let features = variant
        .features
        .iter()
        .map(|feature| format!("\"{feature}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let vars = [
        ("name", args.name.as_str()),
        ("template", args.template.name()),
        ("description", variant.description),
        ("krusta_source", source.as_str()),
        ("krusta_features", features.as_str()),
    ];
    let mut files = COMMON
        .iter()
        .map(|(path, text)| Ok((ProjectPath::try_from(*path)?, render(text, &vars)?)))
        .collect::<Result<Vec<_>>>()?;
    files.push((
        ProjectPath::try_from("src/main.rs")?,
        render(variant.main_rs, &vars)?,
    ));
    files.push((
        ProjectPath::try_from("agents/assistant.md")?,
        variant.instructions.to_owned(),
    ));
    let config = files
        .iter()
        .find(|(path, _)| path.as_str() == "krusta.json")
        .map(|(_, text)| AppConfig::from_json(text))
        .transpose()?;
    if config.is_none_or(|config| config.name != args.name) {
        return Err(template_bug("the template produced an invalid krusta.json"));
    }
    Ok(files)
}

/// Replaces every `{{key}}` with its value, in one pass: a value is never scanned again,
/// so it cannot expand into another placeholder. An unknown key is a bug in a template.
fn render(text: &str, vars: &[(&str, &str)]) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find("}}")
            .ok_or_else(|| template_bug("unclosed `{{` in a template"))?;
        let key = &after[..end];
        let value = vars
            .iter()
            .find_map(|(name, value)| (*name == key).then_some(*value))
            .ok_or_else(|| {
                template_bug(format_args!("unknown placeholder {key:?} in a template"))
            })?;
        out.push_str(value);
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

fn template_bug(message: impl std::fmt::Display) -> Error {
    Error::internal(message.to_string())
}

/// The `krusta` dependency, as TOML key-value pairs inside an inline table.
fn krusta_source(source: &KrustaSource) -> Result<String> {
    match source {
        // Exact (`=`): a pre-release requirement also accepts later, possibly breaking,
        // pre-releases (docs/contributing/library-policy.md).
        KrustaSource::Release => Ok(format!("version = \"={KRUSTA_VERSION}\"")),
        KrustaSource::Git => Ok(format!("git = \"{KRUSTA_GIT}\"")),
        KrustaSource::Path(path) => {
            let path = path.canonicalize().map_err(|err| {
                Error::invalid_input(format!("--krusta-path {}: {err}", path.display()))
                    .with_source(err)
            })?;
            let crate_dir = [path.join("crates").join("krusta"), path.clone()]
                .into_iter()
                .find(|dir| is_krusta_crate(dir))
                .ok_or_else(|| {
                    Error::invalid_input(format!(
                        "--krusta-path {} is not a Krusta checkout (no crates/krusta)",
                        path.display()
                    ))
                })?;
            let text = crate_dir
                .to_str()
                .ok_or_else(|| Error::invalid_input("--krusta-path must be valid UTF-8"))?;
            Ok(format!("path = {}", toml_string(text)?))
        }
    }
}

fn is_krusta_crate(dir: &Path) -> bool {
    fs::read_to_string(dir.join("Cargo.toml")).is_ok_and(|manifest| {
        manifest
            .lines()
            .any(|line| line.trim() == "name = \"krusta\"")
    })
}

/// A TOML basic string. Control characters are refused rather than escaped: no real path
/// needs them.
fn toml_string(text: &str) -> Result<String> {
    if text.chars().any(char::is_control) {
        return Err(Error::invalid_input("path contains control characters"));
    }
    Ok(format!(
        "\"{}\"",
        text.replace('\\', "\\\\").replace('"', "\\\"")
    ))
}

fn write_file(dir: &Path, path: &ProjectPath, contents: &str) -> Result<()> {
    let dest = path.resolve(dir);
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(crate::io_error("cannot create a project directory"))?;
    }
    fs::write(&dest, contents).map_err(crate::io_error("cannot write a project file"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::app::AppName;

    fn args(template: Template) -> NewArgs {
        NewArgs {
            name: AppName::try_from("demo").unwrap(),
            template,
            krusta: KrustaSource::Release,
        }
    }

    fn cargo_toml(args: &NewArgs) -> String {
        render_files(args)
            .unwrap()
            .into_iter()
            .find(|(path, _)| path.as_str() == "Cargo.toml")
            .unwrap()
            .1
    }

    #[test]
    fn depends_on_the_release_of_this_cli_by_default() {
        let cargo = cargo_toml(&args(Template::Basic));
        let expected = format!(
            "krusta = {{ version = \"={}\", features = [",
            env!("CARGO_PKG_VERSION")
        );
        assert!(cargo.contains(&expected), "{cargo}");
        assert!(!cargo.contains("git ="), "{cargo}");
    }

    #[test]
    fn depends_on_git_or_a_path_when_asked() {
        let mut args = args(Template::Basic);
        args.krusta = KrustaSource::Git;
        let cargo = cargo_toml(&args);
        assert!(
            cargo.contains(&format!("krusta = {{ git = \"{KRUSTA_GIT}\", ")),
            "{cargo}"
        );

        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        args.krusta = KrustaSource::Path(root);
        let cargo = cargo_toml(&args);
        assert!(cargo.contains("krusta = { path = \""), "{cargo}");
        assert!(!cargo.contains("version = \"="), "{cargo}");
    }

    #[test]
    fn every_template_renders_completely() {
        for template in Template::ALL {
            let files = render_files(&args(template)).unwrap();
            for (path, text) in &files {
                assert!(
                    !text.contains("{{"),
                    "{} of {}: {text}",
                    path,
                    template.name()
                );
            }
            let cargo = &files
                .iter()
                .find(|(p, _)| p.as_str() == "Cargo.toml")
                .unwrap()
                .1;
            assert!(cargo.contains("name = \"demo\""));
            assert!(cargo.contains(&format!("version = \"={KRUSTA_VERSION}\"")));
            let paths: Vec<_> = files.iter().map(|(p, _)| p.as_str()).collect();
            for expected in [
                "src/main.rs",
                "agents/assistant.md",
                "krusta.json",
                ".gitignore",
            ] {
                assert!(paths.contains(&expected), "{expected}");
            }
        }
    }

    #[test]
    fn render_is_one_pass_and_strict() {
        let vars = [("a", "{{b}}"), ("b", "x")];
        assert_eq!(render("<{{a}}|{{b}}>", &vars).unwrap(), "<{{b}}|x>");
        assert!(render("{{nope}}", &vars).is_err());
        assert!(render("{{a", &vars).is_err());
    }

    #[test]
    fn reserved_names_are_refused() {
        let cwd = std::env::temp_dir().join(format!(
            "krusta-new-reserved-{}",
            krusta_core::id::RunId::generate()
        ));
        fs::create_dir(&cwd).unwrap();
        let names = RESERVED_NAMES.iter().chain(&CARGO_FORBIDDEN_BIN_NAMES);
        for name in names {
            let mut args = args(Template::Basic);
            args.name = AppName::try_from(*name).unwrap();
            let err = run(&args, &cwd).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput, "{name}");
            assert!(!cwd.join(name).exists(), "{name}: a directory was created");
        }
        fs::remove_dir_all(&cwd).unwrap();
    }

    /// The templates copy `secure` on purpose (each is a complete program to read), so the
    /// auth policy must not drift between them.
    #[test]
    fn templates_share_the_same_auth_policy() {
        let section = |template: Template| {
            let code = variant(template).main_rs;
            let start = code.find("/// `krusta dev` serves Studio").unwrap();
            code[start..].to_owned()
        };
        let basic = section(Template::Basic);
        assert!(basic.contains("KRUSTA_API_KEY"));
        for template in [Template::Mcp, Template::Daytona] {
            assert_eq!(section(template), basic, "{}", template.name());
        }
    }

    /// The templates are the first code users copy, so they follow AGENTS.md rule 13: the
    /// project files are read in the sync `fn load` before the runtime starts, never in code
    /// that async code calls; and a cleanup error after serving must not hide the serve
    /// error.
    ///
    /// `load` is called once, from the sync `start`, before `block_on`.
    ///
    /// A heuristic text scan, not a proof: it complements the ignored tests that compile
    /// the generated projects.
    #[test]
    fn templates_keep_blocking_calls_out_of_async_fn() {
        let body = |code: &'static str, signature: &str| {
            let start = code
                .find(signature)
                .unwrap_or_else(|| panic!("no `{signature}`"));
            let end = start
                + code[start..]
                    .find("\n}\n")
                    .unwrap_or_else(|| panic!("`{signature}` has no end"));
            start..end
        };
        for template in Template::ALL {
            let name = template.name();
            let code = variant(template).main_rs;
            assert!(
                !code.contains("tokio::main"),
                "{name}: the runtime starts after load"
            );
            let start = &code[body(code, "\nfn start(")];
            let (Some(loaded), Some(runs)) = (start.find("load()?"), start.find("block_on")) else {
                panic!("{name}: start must call load()? and then block_on");
            };
            assert!(loaded < runs, "{name}: load runs before the runtime");
            assert_eq!(
                code.matches("load()?").count(),
                1,
                "{name}: load is called only from start"
            );
            let load = body(code, "\nfn load(");
            assert!(code[load.clone()].contains("AppConfig::load"), "{name}");
            let outside_load = format!("{}{}", &code[..load.start], &code[load.end..]);
            for blocking in ["AppConfig::load", "read_instructions", "fs::"] {
                assert!(!outside_load.contains(blocking), "{name}: {blocking}");
            }
            let run = &code[body(code, "async fn run(")];
            if let Some(served) = run.find("let served") {
                assert!(
                    !run[served..].contains("?;"),
                    "{name}: a cleanup error hides the serve error"
                );
            }
        }
    }

    #[test]
    fn toml_strings_are_escaped() {
        assert_eq!(toml_string(r#"C:\a "b""#).unwrap(), r#""C:\\a \"b\"""#);
        assert!(toml_string("a\nb").is_err());
    }

    #[test]
    fn refuses_an_existing_directory_and_leaves_it_alone() {
        let cwd =
            std::env::temp_dir().join(format!("krusta-new-{}", krusta_core::id::RunId::generate()));
        fs::create_dir_all(cwd.join("demo")).unwrap();
        fs::write(cwd.join("demo").join("mine.txt"), "keep").unwrap();
        let err = run(&args(Template::Basic), &cwd).unwrap_err();
        assert_eq!(err.code(), krusta_core::ErrorCode::Conflict);
        assert_eq!(fs::read_dir(cwd.join("demo")).unwrap().count(), 1);

        fs::remove_dir_all(cwd.join("demo")).unwrap();
        let dir = run(&args(Template::Basic), &cwd).unwrap();
        AppConfig::load(&dir).unwrap();
        fs::remove_dir_all(cwd).unwrap();
    }
}
