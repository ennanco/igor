use std::os::unix::fs::PermissionsExt;

use super::{
    Daemon, Database, ReportRequestReceipt, Stdio, TestResult, command, fs, project, spawn,
    successful, wait,
};

#[test]
fn pi_report_is_journaled_and_published() -> TestResult {
    const BODY: &str = "# Fake Pi report\n\nThe fixture completed both seeds.\n";

    let temp = tempfile::tempdir()?;
    let home = temp.path().join("home");
    let root = temp.path().join("project");
    project(&home, &root, false)?;
    let mock = temp.path().join("fake-pi");
    let message = serde_json::json!({
        "type": "message_end",
        "message": {
            "role": "assistant", "provider": "fixture", "model": "fake-pi",
            "stopReason": "stop", "content": [{"type": "text", "text": BODY}]
        }
    });
    fs::write(
        &mock,
        format!(
            "#!/bin/sh\nset -eu\n/usr/bin/cat >/dev/null\nprintf '%s\\n' '{}' '{{\"type\":\"agent_settled\",\"aborted\":false}}'\n",
            message
        ),
    )?;
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700))?;
    let mock = mock.canonicalize()?;

    let mut worker = spawn(&home, temp.path(), "worker")?;
    wait(|| {
        assert!(worker.0.try_wait()?.is_none(), "worker exited");
        Ok(command(&home, temp.path())
            .args(["project", "list", "--json"])
            .output()?
            .status
            .success())
    })?;
    successful(
        command(&home, temp.path())
            .args(["project", "add"])
            .arg(&root)
            .arg("--json")
            .output()?,
    )?;
    let family = successful(
        command(&home, &root)
            .args(["family", "submit", "--file", "family.toml", "--json"])
            .output()?,
    )?;
    let family_id = family["family_id"].as_str().ok_or("family id")?;
    wait(|| {
        let detail = successful(
            command(&home, &root)
                .args(["family", "show", family_id, "--json"])
                .output()?,
        )?;
        Ok(detail["generations"]
            .as_array()
            .and_then(|generations| generations.last())
            .is_some_and(|generation| generation["status"] == "comparable"))
    })?;
    let receipt: ReportRequestReceipt = serde_json::from_value(successful(
        command(&home, &root)
            .args([
                "report",
                "generate",
                family_id,
                "--generator",
                "pi",
                "--json",
            ])
            .output()?,
    )?)?;
    assert_eq!(receipt.generator, igor_core::ReportGenerator::Pi);
    assert_eq!(
        receipt.generator_override,
        Some(igor_core::ReportGenerator::Pi)
    );
    assert_eq!(receipt.output, root.join("RESULTS.md"));
    assert!(!receipt.output.exists());

    let mut supervisor = Daemon(
        command(&home, temp.path())
            .arg("supervisor")
            .env("IGOR_REPORT_PI_PROGRAM", &mock)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let runtime = tokio::runtime::Runtime::new()?;
    let db_path = home.join("state/igor/igor.sqlite3");
    let database = runtime.block_on(Database::open(&db_path))?;
    let action = receipt.action_id.to_string();
    wait(|| {
        assert!(supervisor.0.try_wait()?.is_none(), "supervisor exited");
        let state: String = runtime.block_on(
            sqlx::query_scalar("SELECT state FROM actions WHERE id = ?")
                .bind(&action)
                .fetch_one(database.pool()),
        )?;
        assert!(
            !matches!(state.as_str(), "failed" | "cancelled"),
            "report action {state}"
        );
        Ok(state == "succeeded")
    })?;
    let (markdown, evidence, outcome): (Vec<u8>, String, String) = runtime.block_on(
        sqlx::query_as(
            "SELECT o.markdown, o.evidence_json, t.outcome FROM agent_report_outputs o \
             JOIN agent_report_outcomes t ON t.report_run_id = o.report_run_id \
             JOIN report_runs r ON r.id = o.report_run_id WHERE r.action_id = ?",
        )
        .bind(&action)
        .fetch_one(database.pool()),
    )?;
    assert_eq!(outcome, "captured");
    assert_eq!(markdown, BODY.as_bytes());
    let evidence: serde_json::Value = serde_json::from_str(&evidence)?;
    assert_eq!(evidence["backend"], "pi");
    let published = fs::read_to_string(&receipt.output)?;
    let (marker, body) = published.split_once('\n').ok_or("missing report body")?;
    assert!(marker.starts_with("<!-- igor:generated-file:v1 "));
    assert_eq!(body, BODY);

    let request = |generator: &str| -> Result<ReportRequestReceipt, Box<dyn std::error::Error>> {
        Ok(serde_json::from_value(successful(
            command(&home, &root)
                .args([
                    "report",
                    "generate",
                    family_id,
                    "--generator",
                    generator,
                    "--json",
                ])
                .output()?,
        )?)?)
    };
    let deterministic = request("deterministic")?;
    let successful_action = deterministic.action_id.to_string();
    let state = |id: &str| -> Result<(String, Option<String>), sqlx::Error> {
        runtime.block_on(
            sqlx::query_as("SELECT state, last_error FROM actions WHERE id=?")
                .bind(id)
                .fetch_one(database.pool()),
        )
    };
    wait(|| Ok(state(&successful_action)?.0 == "succeeded"))?;
    let previous = fs::read(&deterministic.output)?;
    assert_ne!(previous, published.as_bytes());
    let snapshot = || -> Result<Vec<(String, String, String)>, sqlx::Error> {
        runtime.block_on(sqlx::query_as("SELECT j.id, j.state, a.id || ':' || a.state FROM jobs j JOIN attempts a ON a.job_id=j.id ORDER BY j.id,a.id").fetch_all(database.pool()))
    };
    let experiments = snapshot()?;
    fs::write(&mock, "#!/bin/sh\n/usr/bin/cat >/dev/null\nexit 7\n")?;
    let failed = request("pi")?;
    let failed_action = failed.action_id.to_string();
    wait(|| Ok(state(&failed_action)?.1.as_deref() == Some("report_agent_failed")))?;
    assert_eq!(fs::read(&deterministic.output)?, previous);
    assert_eq!(snapshot()?, experiments);
    let captures: i64 = runtime.block_on(sqlx::query_scalar("SELECT count(*) FROM agent_report_outputs o JOIN report_runs r ON r.id=o.report_run_id WHERE r.action_id=?").bind(&failed_action).fetch_one(database.pool()))?;
    assert_eq!(captures, 0);
    supervisor.stop()?;
    worker.stop()?;
    Ok(())
}
