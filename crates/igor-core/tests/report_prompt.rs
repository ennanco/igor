use std::{
    error::Error,
    fs,
    os::unix::fs::symlink,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};

use igor_core::{
    ActionId, AgentRequest, MAX_REPORT_PROMPT_BYTES, Project, ProjectId, REPORT_PROMPT_VERSION,
    ReportConfig, ReportId, ReportPromptError, initialize_project, load_project_config,
    load_report_prompt,
};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

type TestResult = Result<(), Box<dyn Error>>;
const TEXT: &str = "# Report\r\n\r\nKeep café and whitespace. private-prompt-marker\r\n";

fn git(root: &Path, args: &[&str]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut command = Command::new("git");
    command.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
    let output = command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .arg("--literal-pathspecs")
        .arg("-C")
        .arg(root)
        .args([
            "-c",
            "user.name=Igor Prompt Test",
            "-c",
            "user.email=igor@example.invalid",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(format!("git {args:?}: {}", String::from_utf8_lossy(&output.stderr)).into());
    }
    Ok(output.stdout)
}

struct Fixture {
    temporary: TempDir,
    project: Project,
    config: ReportConfig,
}

impl Fixture {
    fn new(format: &str) -> Result<Self, Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let root = temporary.path().join("project");
        initialize_project(&root, false)?;
        git(
            &root,
            &[
                "init",
                "-q",
                "--template=",
                &format!("--object-format={format}"),
            ],
        )?;
        fs::write(root.join(".igor/report-prompt.md"), TEXT)?;
        git(&root, &["add", ".igor"])?;
        git(&root, &["commit", "-qm", "initial prompt"])?;
        let project = Project {
            id: ProjectId::new(),
            name: "prompt fixture".into(),
            root: root.canonicalize()?,
            config_path: root.join(".igor/project.toml"),
        };
        Ok(Self {
            temporary,
            project,
            config: ReportConfig::default(),
        })
    }

    fn commit_prompt(&self, text: &[u8]) -> TestResult {
        fs::write(self.project.root.join(&self.config.prompt_file), text)?;
        let path = self
            .config
            .prompt_file
            .to_str()
            .ok_or("non UTF-8 fixture path")?;
        git(&self.project.root, &["add", "--", path])?;
        git(&self.project.root, &["commit", "-qm", "change prompt"])?;
        Ok(())
    }
}

#[test]
fn captures_exact_committed_bytes_and_provenance_without_changing_project() -> TestResult {
    let fixture = Fixture::new("sha1")?;
    let before = git(&fixture.project.root, &["status", "--porcelain=v1", "-z"])?;
    let index_before = fs::read(fixture.project.root.join(".git/index"))?;
    let snapshot = load_report_prompt(&fixture.project, &fixture.config)?;
    assert_eq!(snapshot.schema_version(), REPORT_PROMPT_VERSION);
    assert_eq!(snapshot.project_id(), fixture.project.id);
    assert_eq!(
        snapshot.relative_path(),
        Path::new(".igor/report-prompt.md")
    );
    assert_eq!(snapshot.text(), TEXT);
    assert_eq!(snapshot.size_bytes(), TEXT.len() as u64);
    assert_eq!(
        snapshot.sha256(),
        format!("sha256:{:x}", Sha256::digest(TEXT.as_bytes()))
    );
    let head = git(&fixture.project.root, &["rev-parse", "HEAD"])?;
    assert_eq!(snapshot.git_revision(), String::from_utf8(head)?.trim());
    let blob = git(
        &fixture.project.root,
        &["rev-parse", "HEAD:.igor/report-prompt.md"],
    )?;
    assert_eq!(snapshot.git_blob_id(), String::from_utf8(blob)?.trim());
    assert!(!format!("{snapshot:?}").contains("private-prompt-marker"));
    let json = serde_json::to_value(&snapshot)?;
    assert_eq!(json["schema_version"], 1);
    assert_eq!(json["text"], TEXT);
    let resolved = load_project_config(&fixture.project.config_path)?
        .config
        .report;
    assert_eq!(snapshot, load_report_prompt(&fixture.project, &resolved)?);
    assert_eq!(
        index_before,
        fs::read(fixture.project.root.join(".git/index"))?
    );
    assert_eq!(
        before,
        git(&fixture.project.root, &["status", "--porcelain=v1", "-z"])?
    );
    assert!(!fixture.project.root.join(".git/index.lock").exists());
    let request = AgentRequest::new(
        ActionId::new(),
        ReportId::new(),
        fixture.temporary.path().join("future-context"),
        snapshot.text().into(),
        None,
    )?;
    assert_eq!(request.prompt(), TEXT);
    Ok(())
}

#[test]
fn owned_snapshot_survives_later_prompt_and_head_changes() -> TestResult {
    let fixture = Fixture::new("sha1")?;
    let first = load_report_prompt(&fixture.project, &fixture.config)?;
    fixture.commit_prompt(b"# Revised analysis instructions\n")?;
    let second = load_report_prompt(&fixture.project, &fixture.config)?;
    assert_eq!(first.text(), TEXT);
    assert_ne!(first.git_revision(), second.git_revision());
    assert_ne!(first.git_blob_id(), second.git_blob_id());
    assert_ne!(first.sha256(), second.sha256());
    assert_eq!(first.relative_path(), second.relative_path());
    Ok(())
}

#[test]
fn unrelated_dirty_files_are_allowed_but_prompt_and_index_must_match_head() -> TestResult {
    let fixture = Fixture::new("sha1")?;
    fs::write(
        fixture.project.root.join("unrelated.txt"),
        "uncommitted and unrelated",
    )?;
    assert!(load_report_prompt(&fixture.project, &fixture.config).is_ok());
    let path = fixture.project.root.join(&fixture.config.prompt_file);
    fs::write(&path, "changed prompt")?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::NotCommitted { .. })
    ));
    git(&fixture.project.root, &["add", ".igor/report-prompt.md"])?;
    // Even reverting the file is insufficient if the index still stages new bytes.
    fs::write(&path, TEXT)?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::NotCommitted { .. })
    ));
    git(&fixture.project.root, &["add", ".igor/report-prompt.md"])?;
    assert!(load_report_prompt(&fixture.project, &fixture.config).is_ok());
    git(
        &fixture.project.root,
        &["rm", "--cached", ".igor/report-prompt.md"],
    )?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::NotCommitted { .. })
    ));
    Ok(())
}

#[test]
fn untracked_staged_only_and_missing_prompts_do_not_get_an_implicit_default() -> TestResult {
    let mut fixture = Fixture::new("sha1")?;
    fixture.config.prompt_file = "new-prompt.md".into();
    fs::write(
        fixture.project.root.join(&fixture.config.prompt_file),
        "new prompt",
    )?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::NotCommitted { .. })
    ));
    git(&fixture.project.root, &["add", "new-prompt.md"])?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::NotCommitted { .. })
    ));
    fs::remove_file(fixture.project.root.join(&fixture.config.prompt_file))?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::Io { .. })
    ));
    assert!(
        !fixture
            .project
            .root
            .join(&fixture.config.prompt_file)
            .exists()
    );
    Ok(())
}

#[test]
fn rejects_path_escape_symlinks_and_nonregular_files() -> TestResult {
    let mut fixture = Fixture::new("sha1")?;
    let root = fixture.project.root.clone();
    for path in [
        "../outside.md",
        ".git/HEAD",
        "",
        ".igor/../.igor/report-prompt.md",
    ] {
        fixture.config.prompt_file = path.into();
        assert!(matches!(
            load_report_prompt(&fixture.project, &fixture.config),
            Err(ReportPromptError::UnsafePath { .. })
        ));
    }
    fixture.config.prompt_file = fixture.temporary.path().join("outside.md");
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::UnsafePath { .. })
    ));
    symlink(root.join(".igor"), root.join("alias"))?;
    fixture.config.prompt_file = "alias/report-prompt.md".into();
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::UnsafePath { .. })
    ));
    fixture.config.prompt_file = "leaf.md".into();
    symlink(root.join(".igor/report-prompt.md"), root.join("leaf.md"))?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::UnsafePath { .. })
    ));
    fixture.config.prompt_file = ".igor".into();
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::UnsafePath { .. })
    ));
    symlink(&root, fixture.temporary.path().join("project-alias"))?;
    fixture.project.root = fixture.temporary.path().join("project-alias");
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::UnsafePath { .. })
    ));
    Ok(())
}

#[test]
fn validates_committed_text_and_enforces_byte_limit() -> TestResult {
    let fixture = Fixture::new("sha1")?;
    for text in [b"invalid\xff".as_slice(), b" \n", b"embedded\0nul"] {
        fixture.commit_prompt(text)?;
        assert!(matches!(
            load_report_prompt(&fixture.project, &fixture.config),
            Err(ReportPromptError::InvalidText { .. })
        ));
    }
    let mut bytes = vec![b'x'; MAX_REPORT_PROMPT_BYTES as usize];
    fixture.commit_prompt(&bytes)?;
    assert_eq!(
        load_report_prompt(&fixture.project, &fixture.config)?.size_bytes(),
        MAX_REPORT_PROMPT_BYTES
    );
    bytes.push(b'x');
    fs::write(
        fixture.project.root.join(&fixture.config.prompt_file),
        bytes,
    )?;
    assert!(matches!(
        load_report_prompt(&fixture.project, &fixture.config),
        Err(ReportPromptError::TooLarge { .. })
    ));
    Ok(())
}

#[test]
fn configured_filename_is_a_literal_pathspec_including_tabs_and_newlines() -> TestResult {
    let mut fixture = Fixture::new("sha1")?;
    let path = ":(glob)*\t report\n.md";
    fixture.config.prompt_file = path.into();
    fixture.commit_prompt(b"# Literal prompt\n")?;
    let snapshot = load_report_prompt(&fixture.project, &fixture.config)?;
    assert_eq!(snapshot.relative_path(), Path::new(path));
    assert_eq!(snapshot.text(), "# Literal prompt\n");
    Ok(())
}

#[test]
fn sha256_git_objects_work_without_assuming_sha1_identity_lengths() -> TestResult {
    let fixture = Fixture::new("sha256")?;
    let snapshot = load_report_prompt(&fixture.project, &fixture.config)?;
    assert_eq!(snapshot.git_revision().len(), 64);
    assert_eq!(snapshot.git_blob_id().len(), 64);
    assert_eq!(snapshot.text(), TEXT);
    Ok(())
}

#[test]
fn supports_projects_inside_a_repository_and_linked_worktrees() -> TestResult {
    let mut fixture = Fixture::new("sha1")?;
    let nested = fixture.project.root.join("nested");
    initialize_project(&nested, false)?;
    git(&fixture.project.root, &["add", "nested"])?;
    git(&fixture.project.root, &["commit", "-qm", "nested project"])?;
    let mut project = fixture.project.clone();
    project.root = nested;
    project.config_path = project.root.join(".igor/project.toml");
    assert!(
        load_report_prompt(&project, &fixture.config)?
            .text()
            .contains("scientific report")
    );
    let checkout = fixture.temporary.path().join("linked");
    git(
        &fixture.project.root,
        &[
            "worktree",
            "add",
            "--detach",
            checkout.to_str().ok_or("path")?,
            "HEAD",
        ],
    )?;
    fixture.project.root = checkout;
    fixture.project.config_path = fixture.project.root.join(".igor/project.toml");
    assert_eq!(
        load_report_prompt(&fixture.project, &fixture.config)?.text(),
        TEXT
    );
    Ok(())
}

#[test]
#[ignore = "isolated child entry for environment/FIFO tests"]
fn prompt_loader_environment_child() -> TestResult {
    let root = std::env::var_os("IGOR_TEST_PROMPT_ROOT").ok_or("missing child project")?;
    let root = std::path::PathBuf::from(root);
    let project = Project {
        id: ProjectId::new(),
        name: "child fixture".into(),
        config_path: root.join(".igor/project.toml"),
        root,
    };
    let result = load_report_prompt(&project, &ReportConfig::default());
    if std::env::var_os("IGOR_TEST_PROMPT_FIFO").is_some() {
        assert!(matches!(result, Err(ReportPromptError::UnsafePath { .. })));
    } else {
        assert_eq!(result?.text(), TEXT);
    }
    Ok(())
}

fn run_child(command: &mut Command) -> TestResult {
    let mut child = command.spawn()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait()? {
            if !status.success() {
                return Err(format!("child failed: {status}").into());
            }
            return Ok(());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err("prompt loader child exceeded deadline".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn child_command(fixture: &Fixture) -> Result<Command, Box<dyn Error>> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args([
            "--exact",
            "prompt_loader_environment_child",
            "--ignored",
            "--nocapture",
        ])
        .env("IGOR_TEST_PROMPT_ROOT", &fixture.project.root);
    Ok(command)
}

#[test]
fn git_environment_cannot_redirect_the_selected_repository_or_index() -> TestResult {
    let fixture = Fixture::new("sha1")?;
    // The loader must not scan/hash unrelated untracked files either.
    nix::unistd::mkfifo(
        &fixture.project.root.join("unrelated.fifo"),
        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
    )?;
    let other = Fixture::new("sha1")?;
    other.commit_prompt(b"# Wrong repository\n")?;
    let mut child = child_command(&fixture)?;
    child
        .env("GIT_DIR", other.project.root.join(".git"))
        .env("GIT_WORK_TREE", &other.project.root)
        .env("GIT_INDEX_FILE", other.project.root.join(".git/index"))
        .env(
            "GIT_OBJECT_DIRECTORY",
            other.project.root.join(".git/objects"),
        )
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "core.repositoryFormatVersion")
        .env("GIT_CONFIG_VALUE_0", "999999");
    run_child(&mut child)
}

#[test]
fn fifo_prompt_is_rejected_in_a_killable_process() -> TestResult {
    let fixture = Fixture::new("sha1")?;
    let path = fixture.project.root.join(&fixture.config.prompt_file);
    fs::remove_file(&path)?;
    nix::unistd::mkfifo(
        &path,
        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
    )?;
    run_child(child_command(&fixture)?.env("IGOR_TEST_PROMPT_FIFO", "1"))
}
