use std::{
    error::Error,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::PathBuf,
    process::Command,
    thread,
};

use igor_core::{
    ActionId, AgentContextDirectory, AgentContextError, MAX_AGENT_CONTEXT_BYTES,
    MAX_PREVIOUS_REPORT_BYTES, Project, ProjectId, ReportConfig, ReportContext, ReportId,
    ReportPrompt, initialize_project, load_report_prompt, stage_agent_report_context,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

type TestResult = Result<(), Box<dyn Error>>;
const PROMPT: &str = "# Analyze\r\n\r\nOnly supplied data. café\r\n";

fn id(number: u32) -> String {
    format!("00000000-0000-0000-0000-{number:012}")
}

struct Fixture {
    temporary: TempDir,
    base: PathBuf,
    prompt: ReportPrompt,
    context: ReportContext,
    action: ActionId,
    run: ReportId,
}

impl Fixture {
    fn new() -> Result<Self, Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let root = temporary.path().join("project");
        initialize_project(&root, false)?;
        fs::write(root.join(".igor/report-prompt.md"), PROMPT)?;
        for args in [
            vec!["init", "-q", "--template="],
            vec!["add", ".igor"],
            vec!["commit", "-qm", "prompt"],
        ] {
            let mut git = Command::new("git");
            git.env_clear();
            if let Some(path) = std::env::var_os("PATH") {
                git.env("PATH", path);
            }
            let output = git
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .arg("-C")
                .arg(&root)
                .args([
                    "-c",
                    "user.name=Igor Context Test",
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
                return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
            }
        }
        let project = Project {
            id: ProjectId::new(),
            name: "context fixture".into(),
            config_path: root.join(".igor/project.toml"),
            root: root.canonicalize()?,
        };
        let prompt = load_report_prompt(&project, &ReportConfig::default())?;
        let base = temporary.path().join("storage");
        fs::create_dir(&base)?;
        let context = serde_json::from_value(json!({
            "schema_version":1,
            "family":{"id":id(1), "project_id":project.id, "name":"current family"},
            "generation":{"identity":{"id":id(2), "number":2, "source_revision":"experiment-revision",
                "protocol_digest":"sha256:protocol"}, "status":"comparable", "counts":{"succeeded":1}},
            "required_seeds":[7],
            "members":[{"job_id":id(3), "name":"seed seven", "seed":7, "state":"succeeded", "attempts":[{
                "attempt_id":id(4), "sequence":1, "state":"succeeded",
                "source":{"kind":"git", "identity":{"repository":"https://example.invalid/project.git",
                    "root":root, "branch":"main", "revision":"experiment-revision", "dirty":false}},
                "configuration":{"project_digest":"sha256:project", "job_digest":"sha256:job", "contents":[]},
                "metric_schema_version":1, "extractor":null,
                "metrics":{"attempt_id":id(4), "action_state":"succeeded", "last_error":null,
                    "document":{"schema_version":1, "status":"success", "metrics":{"validation.score":0.85}},
                    "selection":null, "metrics":[["validation.score",0.85]]},
                "artifacts":[{"id":id(5), "attempt_id":id(4), "path":temporary.path().join("model.bin"),
                    "role":"model", "sha256":"sha256:model", "size_bytes":50, "state":"published",
                    "lifecycle":"retained", "diagnosis_required":false, "metadata":{}}]
            }]}],
            "history":[{"identity":{"id":id(6),"number":1,"source_revision":"old",
                "protocol_digest":"sha256:protocol"},"status":"complete","counts":{"superseded":1}}],
            "repairs":[], "tools":{"igor_context_builder":"0.1.0", "extractor":null,
                "prompt":null, "provider":null,"model":null}, "ready":true,
            "primary_metrics":[{"name":"validation.score","values":[{"seed":7,"attempt_id":id(4),"value":0.85}]}]
        }))?;
        Ok(Self {
            temporary,
            base,
            prompt,
            context,
            action: ActionId::new(),
            run: ReportId::new(),
        })
    }

    fn stage(&self, previous: Option<&str>) -> Result<AgentContextDirectory, AgentContextError> {
        stage_agent_report_context(
            &self.base,
            self.action,
            self.run,
            &self.context,
            &self.prompt,
            previous,
        )
    }

    fn replace_prompt(&mut self, text: &str, path: &str) -> TestResult {
        let root = self.temporary.path().join("project");
        fs::write(root.join(path), text)?;
        for args in [
            vec!["add", "--", path],
            vec!["commit", "-qm", "update prompt"],
        ] {
            let mut git = Command::new("git");
            git.env_clear();
            if let Some(path) = std::env::var_os("PATH") {
                git.env("PATH", path);
            }
            let output = git
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .arg("--literal-pathspecs")
                .arg("-C")
                .arg(&root)
                .args([
                    "-c",
                    "user.name=Igor Context Test",
                    "-c",
                    "user.email=igor@example.invalid",
                    "-c",
                    "commit.gpgSign=false",
                ])
                .args(args)
                .output()?;
            if !output.status.success() {
                return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
            }
        }
        let project = Project {
            id: self.context.family.project_id,
            name: "prompt fixture".into(),
            config_path: root.join(".igor/project.toml"),
            root,
        };
        self.prompt = load_report_prompt(
            &project,
            &ReportConfig {
                prompt_file: path.into(),
                ..ReportConfig::default()
            },
        )?;
        Ok(())
    }
}

fn json_file(directory: &AgentContextDirectory, name: &str) -> Result<Value, Box<dyn Error>> {
    Ok(serde_json::from_slice(&fs::read(
        directory.path().join(name),
    )?)?)
}

#[test]
fn materializes_private_complete_snapshot_with_independent_hash_evidence() -> TestResult {
    let fixture = Fixture::new()?;
    let previous = "# Previous report\r\nNo file lookup.\r\n";
    let context_bytes = serde_json::to_vec(&fixture.context)?;
    let directory = fixture.stage(Some(previous))?;
    directory.verify()?;
    assert_eq!(fs::metadata(directory.path())?.mode() & 0o777, 0o700);
    let projected_bytes = fs::read(directory.path().join("context.json"))?;
    assert_ne!(projected_bytes, context_bytes);
    assert_eq!(
        directory.manifest().projection_version,
        igor_core::AGENT_PROJECTION_VERSION
    );
    assert_eq!(
        directory.manifest().projected_context_sha256,
        format!("sha256:{:x}", Sha256::digest(&projected_bytes))
    );
    assert_eq!(
        fs::read(directory.path().join("prompt.md"))?,
        PROMPT.as_bytes()
    );
    assert_eq!(
        fs::read(directory.path().join("previous-report.md"))?,
        previous.as_bytes()
    );
    assert_eq!(
        directory.manifest().source_context_sha256,
        format!("sha256:{:x}", Sha256::digest(&context_bytes))
    );
    assert_eq!(directory.manifest().prompt.sha256, fixture.prompt.sha256());
    assert_eq!(
        directory.manifest().prompt.git_revision,
        fixture.prompt.git_revision()
    );
    assert_eq!(directory.manifest().action_id, fixture.action);
    assert_eq!(directory.manifest().report_run_id, fixture.run);
    assert_eq!(
        directory.manifest().project_id,
        fixture.context.family.project_id
    );
    let manifest_bytes = fs::read(directory.path().join("manifest.json"))?;
    assert_eq!(
        directory.manifest_sha256(),
        format!("sha256:{:x}", Sha256::digest(&manifest_bytes))
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&manifest_bytes)?,
        serde_json::to_value(directory.manifest())?
    );
    let mut names: Vec<_> = fs::read_dir(directory.path())?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    names.sort();
    let expected = [
        "artifacts.json",
        "attempts.json",
        "context.json",
        "family.json",
        "manifest.json",
        "metrics.json",
        "previous-report.md",
        "prompt.md",
    ];
    assert_eq!(names, expected.map(std::ffi::OsString::from));
    for (name, expected) in &directory.manifest().files {
        let path = directory.path().join(name);
        assert_eq!(fs::metadata(&path)?.mode() & 0o777, 0o600);
        let bytes = fs::read(path)?;
        assert_eq!(expected.size_bytes, bytes.len() as u64);
        assert_eq!(
            expected.sha256,
            format!("sha256:{:x}", Sha256::digest(&bytes))
        );
    }
    assert_eq!(
        fs::metadata(directory.path().join("manifest.json"))?.mode() & 0o777,
        0o600
    );
    assert_eq!(
        json_file(&directory, "family.json")?["history"][0]["identity"]["id"],
        id(6)
    );
    assert_eq!(
        json_file(&directory, "metrics.json")?[0]["values"][0]["value"],
        0.85
    );
    assert_eq!(
        json_file(&directory, "attempts.json")?[0]["attempts"][0]["attempt_id"],
        id(4)
    );
    assert_eq!(
        json_file(&directory, "artifacts.json")?[0]["artifacts"][0]["id"],
        id(5)
    );
    let request = directory.agent_request(&fixture.prompt, None)?;
    assert_eq!(request.context_directory(), directory.path());
    let input: Value =
        serde_json::from_slice(request.serialized_report_input().ok_or("missing input")?)?;
    assert_eq!(
        input["schema_version"],
        igor_core::AGENT_REPORT_INPUT_VERSION
    );
    assert_eq!(input["report_prompt"], PROMPT);
    assert_eq!(
        input["report_context"],
        json_file(&directory, "context.json")?
    );
    assert_eq!(input["previous_report"], previous);
    assert!(!format!("{request:?}").contains(PROMPT));
    assert_eq!(context_bytes, serde_json::to_vec(&fixture.context)?);
    Ok(())
}

#[test]
fn concurrent_identical_snapshots_have_unique_paths_and_stable_manifests() -> TestResult {
    let fixture = Fixture::new()?;
    let (left, right) = thread::scope(|scope| {
        let left = scope.spawn(|| fixture.stage(None));
        let right = scope.spawn(|| fixture.stage(None));
        Ok::<_, Box<dyn Error>>((
            left.join().map_err(|_| "left panic")??,
            right.join().map_err(|_| "right panic")??,
        ))
    })?;
    assert_ne!(left.path(), right.path());
    assert_eq!(left.manifest_sha256(), right.manifest_sha256());
    assert!(!left.path().join("previous-report.md").exists());
    let path = left.path().to_path_buf();
    drop(left);
    assert!(!path.exists());
    right.verify()?;
    drop(right);
    assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    Ok(())
}

#[test]
fn never_reads_project_artifacts_or_previous_report_paths() -> TestResult {
    let fixture = Fixture::new()?;
    let artifact = fixture.temporary.path().join("model.bin");
    let unrelated = fixture.temporary.path().join("private-config.toml");
    fs::write(&artifact, "private model bytes not copied")?;
    fs::write(&unrelated, "unrelated private bytes not copied")?;
    let directory = fixture.stage(Some("no-such-file-to-open.md"))?;
    for entry in fs::read_dir(directory.path())? {
        let bytes = fs::read(entry?.path())?;
        assert!(!String::from_utf8(bytes)?.contains("private model bytes not copied"));
    }
    assert_eq!(
        fs::read_to_string(directory.path().join("previous-report.md"))?,
        "no-such-file-to-open.md"
    );
    drop(directory);
    assert_eq!(
        fs::read_to_string(artifact)?,
        "private model bytes not copied"
    );
    assert_eq!(
        fs::read_to_string(unrelated)?,
        "unrelated private bytes not copied"
    );
    Ok(())
}

#[test]
fn supports_provisional_context_and_distinguishes_empty_from_absent_previous_report() -> TestResult
{
    let mut fixture = Fixture::new()?;
    fixture.context.ready = false;
    fixture.context.primary_metrics = None;
    let absent = fixture.stage(None)?;
    let empty = fixture.stage(Some(""))?;
    assert_eq!(json_file(&absent, "metrics.json")?, Value::Null);
    assert_eq!(json_file(&absent, "family.json")?["ready"], false);
    assert_ne!(absent.manifest_sha256(), empty.manifest_sha256());
    assert!(!absent.manifest().files.contains_key("previous-report.md"));
    assert_eq!(
        empty
            .manifest()
            .files
            .get("previous-report.md")
            .ok_or("missing previous")?
            .size_bytes,
        0
    );
    Ok(())
}

#[test]
fn invalid_inputs_and_size_limits_fail_before_creating_a_directory() -> TestResult {
    let mut fixture = Fixture::new()?;
    fixture.context.schema_version += 1;
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::InvalidInput { .. })
    ));
    fixture.context.schema_version -= 1;
    let original = fixture.context.family.project_id;
    fixture.context.family.project_id = ProjectId::new();
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::InvalidInput { .. })
    ));
    fixture.context.family.project_id = original;
    let huge_previous = "x".repeat(MAX_PREVIOUS_REPORT_BYTES as usize + 1);
    assert!(matches!(
        fixture.stage(Some(&huge_previous)),
        Err(AgentContextError::TooLarge { .. })
    ));
    fixture.context.family.name = "x".repeat(MAX_AGENT_CONTEXT_BYTES as usize + 1);
    // Excluded fields are hashed, not copied; raw-source hashing is still bounded.
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::TooLarge { .. })
    ));
    fixture.context.family.name = "normal".into();
    fixture.context.primary_metrics.as_mut().ok_or("series")?[0].values[0].value = f64::NAN;
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::InvalidInput { .. })
    ));
    assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    Ok(())
}

#[test]
fn rejects_missing_relative_symlinked_and_writable_shared_bases() -> TestResult {
    let mut fixture = Fixture::new()?;
    let base = fixture.base.clone();
    for bad in [
        PathBuf::from("relative"),
        fixture.temporary.path().join("missing"),
    ] {
        fixture.base = bad;
        assert!(fixture.stage(None).is_err());
    }
    let alias = fixture.temporary.path().join("alias");
    symlink(&base, &alias)?;
    fixture.base = alias;
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::UnsafePath { .. })
    ));
    fixture.base = base;
    fs::set_permissions(&fixture.base, fs::Permissions::from_mode(0o777))?;
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::UnsafePath { .. })
    ));
    fs::set_permissions(&fixture.base, fs::Permissions::from_mode(0o700))?;
    assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    Ok(())
}

#[test]
fn cleanup_preflight_preserves_changed_linked_or_unknown_entries_and_can_retry() -> TestResult {
    let fixture = Fixture::new()?;
    for mutation in [
        "bytes",
        "manifest",
        "replacement",
        "symlink",
        "hardlink",
        "unknown",
        "nested",
        "permissions",
    ] {
        let mut directory = fixture.stage(None)?;
        let target = directory.path().join(if mutation == "manifest" {
            "manifest.json"
        } else {
            "prompt.md"
        });
        let original = fs::read(&target)?;
        let saved = fixture.base.join("saved-original");
        let foreign = fixture.base.join("foreign.txt");
        fs::write(&foreign, "foreign bytes")?;
        match mutation {
            "bytes" | "manifest" => fs::write(&target, "edited by another actor")?,
            "replacement" => {
                fs::rename(&target, &saved)?;
                fs::write(&target, &original)?;
            }
            "symlink" => {
                fs::rename(&target, &saved)?;
                symlink(&foreign, &target)?;
            }
            "hardlink" => fs::hard_link(&target, &saved)?,
            "unknown" => fs::write(directory.path().join("notes.md"), "new notes")?,
            "nested" => {
                fs::create_dir(directory.path().join("extra"))?;
                fs::write(directory.path().join("extra/notes"), "new notes")?;
            }
            "permissions" => fs::set_permissions(&target, fs::Permissions::from_mode(0o640))?,
            _ => unreachable!(),
        }
        assert!(directory.verify().is_err(), "{mutation}");
        assert!(directory.cleanup().is_err(), "{mutation}");
        assert!(
            directory.path().join("context.json").exists(),
            "preflight must precede removals"
        );
        assert_eq!(fs::read_to_string(&foreign)?, "foreign bytes");
        match mutation {
            "bytes" | "manifest" => fs::write(&target, original)?,
            "replacement" | "symlink" => {
                fs::remove_file(&target)?;
                fs::rename(&saved, &target)?;
            }
            "hardlink" => fs::remove_file(&saved)?,
            "unknown" => fs::remove_file(directory.path().join("notes.md"))?,
            "nested" => {
                fs::remove_file(directory.path().join("extra/notes"))?;
                fs::remove_dir(directory.path().join("extra"))?;
            }
            "permissions" => fs::set_permissions(&target, fs::Permissions::from_mode(0o600))?,
            _ => unreachable!(),
        }
        directory.cleanup()?;
        directory.cleanup()?;
        assert!(!directory.path().exists());
        fs::remove_file(foreign)?;
    }
    Ok(())
}

#[test]
fn missing_owned_files_allow_cleanup_but_drop_preserves_a_foreign_replacement() -> TestResult {
    let fixture = Fixture::new()?;
    let mut directory = fixture.stage(None)?;
    fs::remove_file(directory.path().join("prompt.md"))?;
    assert!(directory.verify().is_err());
    directory.cleanup()?;
    assert!(!directory.path().exists());
    let directory = fixture.stage(None)?;
    let path = directory.path().to_path_buf();
    fs::write(path.join("prompt.md"), "foreign edit")?;
    drop(directory);
    assert_eq!(fs::read_to_string(path.join("prompt.md"))?, "foreign edit");
    assert!(path.join("context.json").exists());
    Ok(())
}

#[test]
fn namespace_and_ancestor_replacement_preserve_both_original_and_foreign_directories() -> TestResult
{
    let mut fixture = Fixture::new()?;
    let container = fixture.temporary.path().join("container");
    fs::create_dir(&container)?;
    fixture.base = container.join("base");
    fs::create_dir(&fixture.base)?;
    let mut directory = fixture.stage(None)?;
    let path = directory.path().to_path_buf();
    let saved = fixture.base.join("original-context");
    fs::rename(&path, &saved)?;
    fs::create_dir(&path)?;
    fs::write(path.join("foreign"), "preserve")?;
    assert!(directory.cleanup().is_err());
    assert!(saved.join("context.json").exists());
    assert_eq!(fs::read_to_string(path.join("foreign"))?, "preserve");
    fs::remove_file(path.join("foreign"))?;
    fs::remove_dir(&path)?;
    fs::rename(saved, &path)?;
    directory.verify()?;
    let saved_container = fixture.temporary.path().join("old-container");
    fs::rename(&container, &saved_container)?;
    fs::create_dir(&container)?;
    fs::create_dir(&fixture.base)?;
    fs::write(fixture.base.join("foreign"), "preserve base")?;
    assert!(directory.cleanup().is_err());
    assert_eq!(
        fs::read_to_string(fixture.base.join("foreign"))?,
        "preserve base"
    );
    fs::remove_file(fixture.base.join("foreign"))?;
    fs::remove_dir(&fixture.base)?;
    fs::remove_dir(&container)?;
    fs::rename(saved_container, container)?;
    directory.cleanup()?;
    Ok(())
}

#[test]
#[ignore = "isolated exec child entry; invoked by descriptor test"]
fn context_descriptor_child() -> TestResult {
    let base = PathBuf::from(std::env::var_os("IGOR_TEST_CONTEXT_BASE").ok_or("missing base")?);
    for entry in fs::read_dir("/proc/self/fd")? {
        let path = entry?.path();
        // The directory iterator's own temporary fd can disappear between calls.
        match fs::read_link(path) {
            Ok(target) => assert!(
                !target.starts_with(&base),
                "inherited storage descriptor: {target:?}"
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

#[test]
fn exec_child_does_not_inherit_private_storage_descriptors() -> TestResult {
    let fixture = Fixture::new()?;
    let directory = fixture.stage(None)?;
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "context_descriptor_child",
            "--ignored",
            "--nocapture",
        ])
        .env("IGOR_TEST_CONTEXT_BASE", &fixture.base)
        .status()?;
    assert!(status.success());
    directory.verify()?;
    Ok(())
}

#[test]
fn all_views_exclude_raw_paths_errors_metadata_and_repair_payloads() -> TestResult {
    use igor_core::{ArtifactRole, ContentIdentity, ContentRole, ReportExtractor, SourceIdentity};
    let mut fixture = Fixture::new()?;
    fixture.context.family.name = "FAMILY_PRIVATE_SENTINEL".into();
    fixture.context.generation.identity.source_revision = "a".repeat(40);
    fixture.context.generation.identity.protocol_digest = format!("sha256:{}", "b".repeat(64));
    fixture
        .context
        .generation
        .counts
        .insert("COUNT_PRIVATE_SENTINEL".into(), 99);
    fixture.context.members[0].name = "JOB_PRIVATE_SENTINEL".into();
    let attempt = &mut fixture.context.members[0].attempts[0];
    if let SourceIdentity::Git(git) = &mut attempt.source {
        git.root = "/home/example/ROOT_PRIVATE_SENTINEL".into();
        git.repository =
            "https://user:URL_PRIVATE_SENTINEL@example.invalid/repo?token=EXAMPLE_ONLY".into();
        git.branch = Some("BRANCH_PRIVATE_SENTINEL".into());
        git.revision = "a".repeat(40);
    }
    attempt.configuration.project_digest = "DIGEST_PRIVATE_SENTINEL".into();
    attempt.configuration.job_digest = format!("sha256:{}", "c".repeat(64));
    attempt.configuration.contents.push(ContentIdentity {
        path: "/home/example/CONFIG_PRIVATE_SENTINEL".into(),
        role: ContentRole::ScientificConfiguration,
        sha256: format!("sha256:{}", "d".repeat(64)),
        size_bytes: 42,
    });
    attempt.extractor = Some(ReportExtractor {
        program: "/usr/bin/EXTRACTOR_PRIVATE_SENTINEL".into(),
        command_sha256: format!("sha256:{}", "e".repeat(64)),
    });
    attempt.metrics.last_error = Some("Authorization: Bearer ERROR_PRIVATE_SENTINEL".into());
    attempt.metrics.document = Some(json!({"schema_version":1,"status":"success",
        "metrics":{"validation.score":0.85,"environment":"METRIC_STRING_PRIVATE_SENTINEL"},
        "classes":{"café":{"f1":0.75,"support":u64::MAX,"note":"CLASS_PRIVATE_SENTINEL"}},
        "environment":{"api_key":"ENV_PRIVATE_SENTINEL"},"logs":"LOG_PRIVATE_SENTINEL",
        "artifacts":[{"path":"DOC_ARTIFACT_PRIVATE_SENTINEL"}]}));
    attempt.metrics.selection = Some(
        json!({"split":"validation","metric":"validation.score","value":0.85,
        "epoch":3,"trained_epochs":9,"checkpoint":"/home/example/CHECKPOINT_PRIVATE_SENTINEL",
        "password":"SELECTION_PRIVATE_SENTINEL"}),
    );
    attempt.artifacts[0].path = "/home/example/ARTIFACT_PATH_PRIVATE_SENTINEL".into();
    attempt.artifacts[0].role = ArtifactRole::Other("ROLE_PRIVATE_SENTINEL".into());
    attempt.artifacts[0].sha256 = Some("ARTIFACT_DIGEST_PRIVATE_SENTINEL".into());
    attempt.artifacts[0].metadata = json!({"published_path":"/home/example/PUBLISHED_PRIVATE_SENTINEL",
        "credentials":{"token":"ARTIFACT_META_PRIVATE_SENTINEL"}});
    fixture.context.repairs.push(serde_json::from_value(json!({
        "recovery_id":id(20),"generation_id":id(6),"attempt_id":id(4),"state":"succeeded",
        "diagnosis":{"text":"DIAGNOSIS_PRIVATE_SENTINEL"},"patch":{"diff":"PATCH_PRIVATE_SENTINEL"},
        "validation":{"stdout":"VALIDATION_PRIVATE_SENTINEL"},"decision":{"reason":"DECISION_PRIVATE_SENTINEL"},
        "worktree":{"path":"/home/example/WORKTREE_PRIVATE_SENTINEL"}}))?);
    fixture.context.tools.igor_context_builder = "/home/example/VERSION_PRIVATE_SENTINEL".into();
    fixture.context.tools.extractor = Some("TOOL_PRIVATE_SENTINEL".into());
    fixture.context.tools.prompt = Some("TOOL_PROMPT_PRIVATE_SENTINEL".into());
    fixture.context.tools.provider = Some("TOOL_PROVIDER_PRIVATE_SENTINEL".into());
    fixture.context.tools.model = Some("TOOL_MODEL_PRIVATE_SENTINEL".into());
    let original = serde_json::to_vec(&fixture.context)?;
    let directory = fixture.stage(None)?;
    for file in fs::read_dir(directory.path())? {
        let text = fs::read_to_string(file?.path())?;
        assert!(
            !text.contains("PRIVATE_SENTINEL"),
            "raw data escaped into a view"
        );
        assert!(!text.contains("/home/example"));
    }
    let context = json_file(&directory, "context.json")?;
    assert!(context["family"].get("name").is_none());
    assert_eq!(
        context["generation"]["identity"]["source_revision"],
        "a".repeat(40)
    );
    assert!(context["members"][0].get("name").is_none());
    let attempt = &context["members"][0]["attempts"][0];
    assert!(attempt["source"].get("root").is_none());
    assert!(attempt["source"].get("repository").is_none());
    assert!(
        attempt["configuration"]["contents"][0]
            .get("path")
            .is_none()
    );
    assert!(attempt["metrics"].get("last_error").is_none());
    assert_eq!(
        attempt["metrics"]["document"]["classes"]["café"]["support"],
        json!(u64::MAX)
    );
    assert_eq!(attempt["metrics"]["selection"]["epoch"], 3);
    assert!(attempt["metrics"]["selection"].get("checkpoint").is_none());
    assert!(attempt["artifacts"][0].get("path").is_none());
    assert!(attempt["artifacts"][0].get("metadata").is_none());
    assert_eq!(attempt["artifacts"][0]["role"], "other");
    assert!(context["repairs"][0].get("patch").is_none());
    assert_eq!(context["repairs"][0]["patch_recorded"], true);
    assert_eq!(
        directory.manifest().source_context_sha256,
        format!("sha256:{:x}", Sha256::digest(&original))
    );
    assert_ne!(
        directory.manifest().source_context_sha256,
        directory.manifest().projected_context_sha256
    );
    assert_eq!(serde_json::to_vec(&fixture.context)?, original);
    // Raw-only changes remain traceable, without altering any agent projection.
    fixture.context.family.name = "DIFFERENT_PRIVATE_SENTINEL".into();
    let changed = fixture.stage(None)?;
    assert_eq!(
        directory.manifest().projected_context_sha256,
        changed.manifest().projected_context_sha256
    );
    assert_ne!(
        directory.manifest().source_context_sha256,
        changed.manifest().source_context_sha256
    );
    Ok(())
}

#[test]
fn rejects_recognizable_credentials_and_host_paths_without_writing_or_echoing_them() -> TestResult {
    let mut fixture = Fixture::new()?;
    let samples = [
        "API_KEY=EXAMPLE_ONLY",
        "MY_TOKEN=EXAMPLE_ONLY",
        "mysecret=EXAMPLE_ONLY",
        "SECRET_KEY=EXAMPLE_ONLY",
        "AWS_SECRET_ACCESS_KEY=EXAMPLE_ONLY",
        "password: EXAMPLE_ONLY",
        "Authorization: Bearer EXAMPLE_ONLY",
        "-----BEGIN PRIVATE KEY-----\nEXAMPLE_ONLY\n-----END PRIVATE KEY-----",
        "-----BEGIN PGP PRIVATE KEY BLOCK-----\nEXAMPLE_ONLY\n-----END PGP PRIVATE KEY BLOCK-----",
        "sk-proj-EXAMPLE_ONLY_NOT_A_REAL_KEY_1234567890",
        "ghp_EXAMPLE_ONLY_NOT_A_REAL_TOKEN_12345",
        "123456789:EXAMPLE_ONLY_NOT_A_REAL_BOT_TOKEN",
        "123456789:EXAMPLE_ONLY_NOT_A_REAL_BOT_TOKEN.",
        "AKIAEXAMPLEONLY0000000000",
        "eyJleGFtcGxlIjp0cnVlfQ.eyJub3RyZWFsIjp0cnVlfQ.ZmFrZQ",
        "https://user:EXAMPLE_ONLY@example.invalid/report",
        "https://example.invalid/?api_key=EXAMPLE_ONLY",
        "/home/example/local-data",
        "file:///tmp/local-artifact",
        r"C:\Users\example\local-data",
        r"\\example\share\local-data",
        ".env",
        ".envrc",
        "../private-notes",
        "embedded\0nul",
    ];
    for sample in samples {
        let error = fixture
            .stage(Some(sample))
            .err()
            .ok_or("unsafe previous report accepted")?;
        assert!(matches!(error, AgentContextError::SensitiveContent { .. }));
        assert!(!format!("{error:?} {error}").contains(sample));
        assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    }
    for sample in samples {
        // NUL is already rejected by the versioned prompt loader itself.
        if sample.contains('\0') {
            continue;
        }
        fixture.replace_prompt(sample, ".igor/report-prompt.md")?;
        assert!(matches!(
            fixture.stage(None),
            Err(AgentContextError::SensitiveContent { .. })
        ));
        assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    }
    fixture.replace_prompt("unrecognizable-opaque-value", ".env")?;
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::SensitiveContent {
            field: "prompt path"
        })
    ));
    Ok(())
}

#[test]
fn preserves_scientific_labels_hashes_and_public_urls_but_rejects_sensitive_labels() -> TestResult {
    let mut fixture = Fixture::new()?;
    let public_text = format!(
        "Basic analysis and token accuracy.\nhttps://example.invalid/research\nsha256:{}\n",
        "a".repeat(64)
    );
    fixture.replace_prompt(&public_text, ".igor/report-prompt.md")?;
    fixture.context.primary_metrics.as_mut().ok_or("series")?[0].name =
        "validation/token_accuracy".into();
    fixture.context.members[0].attempts[0].metrics.metrics[0].0 = "token_accuracy".into();
    fixture.context.members[0].attempts[0]
        .metrics
        .metrics
        .push(("risk-adjusted-normalized-score".into(), 0.4));
    let directory = fixture.stage(Some("Previous macro-F1: 0.8"))?;
    assert_eq!(
        fs::read_to_string(directory.path().join("prompt.md"))?,
        public_text
    );
    assert_eq!(
        json_file(&directory, "metrics.json")?[0]["name"],
        "validation/token_accuracy"
    );
    drop(directory);
    fixture.context.primary_metrics.as_mut().ok_or("series")?[0].name = "api_key".into();
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::SensitiveContent { .. })
    ));
    fixture.context.primary_metrics.as_mut().ok_or("series")?[0].name = "validation.score".into();
    fixture.context.members[0].attempts[0].metrics.metrics[0].0 = "password.score".into();
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::SensitiveContent { .. })
    ));
    fixture.context.members[0].attempts[0].metrics.metrics[0].0 = "validation.score".into();
    fixture.context.members[0].attempts[0].metrics.document =
        Some(json!({"schema_version":1,"status":"success","metrics":{},
        "classes":{"sk-proj-EXAMPLE_ONLY_NOT_A_REAL_KEY_1234567890":{"f1":0.8}}}));
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::SensitiveContent { .. })
    ));
    assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    Ok(())
}

#[test]
fn adapter_request_requires_the_matching_prompt_and_an_unchanged_staged_bundle() -> TestResult {
    let fixture = Fixture::new()?;
    let other = Fixture::new()?;
    let directory = fixture.stage(None)?;
    let request = directory.agent_request(&fixture.prompt, None)?;
    let frozen = request
        .serialized_report_input()
        .ok_or("missing input")?
        .to_vec();
    // Same text/hash from a different project is not interchangeable provenance.
    assert_eq!(other.prompt.sha256(), fixture.prompt.sha256());
    assert!(matches!(
        directory.agent_request(&other.prompt, None),
        Err(AgentContextError::InvalidInput { .. })
    ));
    fs::write(directory.path().join("context.json"), "rewritten")?;
    assert_eq!(request.serialized_report_input(), Some(frozen.as_slice()));
    assert!(directory.agent_request(&fixture.prompt, None).is_err());
    Ok(())
}

#[test]
fn projected_views_share_one_aggregate_budget_even_when_source_fits() -> TestResult {
    let mut fixture = Fixture::new()?;
    let value = fixture.context.primary_metrics.as_ref().ok_or("series")?[0].values[0].clone();
    let item_size = serde_json::to_vec(&value)?.len() + 1;
    let count = (MAX_AGENT_CONTEXT_BYTES as usize / 2 + 4096) / item_size;
    fixture.context.primary_metrics.as_mut().ok_or("series")?[0].values = vec![value; count];
    assert!(serde_json::to_vec(&fixture.context)?.len() < MAX_AGENT_CONTEXT_BYTES as usize);
    assert!(matches!(
        fixture.stage(None),
        Err(AgentContextError::TooLarge {
            limit_bytes: MAX_AGENT_CONTEXT_BYTES
        })
    ));
    assert_eq!(fs::read_dir(&fixture.base)?.count(), 0);
    Ok(())
}
