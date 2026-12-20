//! The 72-hour soak launcher (`scripts/run_72h_soak_gcp.sh`) creates a VM only after its project,
//! region, subnet and firewall checks pass.
//!
//! Each case runs the script under bash with a stub `gcloud` first on PATH. The stub records its
//! arguments and answers the project-label, subnet and firewall queries, so no test reaches
//! Google Cloud. HOME and XDG_CONFIG_HOME point into a scratch directory and the environment is
//! cleared, so an operator's own soak configuration never leaks into a case.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const PROJECT: &str = "soak-allowed";
const OTHER_PROJECT: &str = "soak-other";
const LABEL_KEY: &str = "env";
const LABEL_VALUE: &str = "staging";
const REGION: &str = "us-central1";
const ZONE: &str = "us-central1-a";
const SUBNET: &str = "soak-subnet";
const TAG: &str = "soak-isolated";
const NETWORK: &str =
    "https://www.googleapis.com/compute/v1/projects/soak-allowed/global/networks/soak-net";
const OTHER_NETWORK: &str =
    "https://www.googleapis.com/compute/v1/projects/soak-allowed/global/networks/other-net";

/// Answers only the calls the launcher makes; anything else fails loudly.
const STUB_GCLOUD: &str = r#"printf '%s\n' "$*" >> "$STUB_LOG"
if [ "$1 $2" = "projects describe" ]; then
  for a in "$@"; do
    if [ "$a" = "--format=value(labels.$STUB_LABEL_KEY)" ]; then
      printf '%s\n' "$STUB_LABEL_VALUE"
      exit 0
    fi
  done
  printf '\n'
  exit 0
fi
if [ "$1 $2 $3 $4" = "compute networks subnets describe" ]; then
  region=""
  prev=""
  for a in "$@"; do
    if [ "$prev" = "--region" ]; then region="$a"; fi
    prev="$a"
  done
  if [ "$region" = "$STUB_SUBNET_REGION" ]; then
    printf '%s\n' "$STUB_NETWORK"
    exit 0
  fi
  echo "ERROR: (gcloud.compute.networks.subnets.describe) subnet not found" >&2
  exit 1
fi
if [ "$1 $2 $3" = "compute firewall-rules list" ]; then
  cat "$STUB_FIREWALL_JSON"
  exit 0
fi
if [ "$1 $2 $3" = "compute instances create" ]; then
  exit 0
fi
echo "stub gcloud: unexpected call: $*" >&2
exit 2
"#;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "soak-guard-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    Scratch(dir)
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Absolute path of bash on the test's PATH.
fn bash() -> PathBuf {
    let out = Command::new("bash")
        .args(["-c", "command -v bash"])
        .output()
        .unwrap_or_else(|err| panic!("start bash: {err}"));
    let path = text(&out.stdout).trim().to_owned();
    assert!(
        out.status.success() && path.starts_with('/'),
        "bash is not an executable on PATH: {path:?}"
    );
    PathBuf::from(path)
}

/// Writes the stub `gcloud` as an executable bash script at `path`.
fn write_stub(path: &Path, bash: &Path) {
    fs::write(path, format!("#!{}\n{STUB_GCLOUD}", bash.display())).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn rule(
    name: &str,
    network: &str,
    priority: u32,
    action: &str,
    sources: &[&str],
    targets: &[&str],
) -> String {
    let quote = |items: &[&str]| {
        items
            .iter()
            .map(|item| format!("\"{item}\""))
            .collect::<Vec<_>>()
            .join(",")
    };
    let targets = if targets.is_empty() {
        String::new()
    } else {
        format!(r#","targetTags":[{}]"#, quote(targets))
    };
    format!(
        r#"{{"name":"{name}","network":"{network}","direction":"INGRESS","priority":{priority},"sourceRanges":[{}]{targets},{action},"disabled":false}}"#,
        quote(sources)
    )
}

fn deny_all(priority: u32, network: &str, tag: &str) -> String {
    rule(
        "soak-deny-all",
        network,
        priority,
        r#""denied":[{"IPProtocol":"all"}]"#,
        &["0.0.0.0/0"],
        &[tag],
    )
}

fn iap_allow(priority: u32, ports: &str) -> String {
    rule(
        "allow-iap",
        NETWORK,
        priority,
        &format!(r#""allowed":[{{"IPProtocol":"tcp","ports":[{ports}]}}]"#),
        &["35.235.240.0/20"],
        &[],
    )
}

/// An allow rule with no target tags, so it applies to every instance on the network.
fn allow_internal(priority: u32) -> String {
    rule(
        "allow-internal",
        NETWORK,
        priority,
        r#""allowed":[{"IPProtocol":"tcp","ports":["0-65535"]}]"#,
        &["10.128.0.0/9"],
        &[],
    )
}

/// An allow rule for a tag the soak VM does not carry.
fn allow_web_other_tag(priority: u32) -> String {
    rule(
        "allow-web",
        NETWORK,
        priority,
        r#""allowed":[{"IPProtocol":"tcp","ports":["443"]}]"#,
        &["0.0.0.0/0"],
        &["web"],
    )
}

fn rules(items: &[String]) -> String {
    format!("[{}]", items.join(","))
}

fn operator_config(projects: &str) -> String {
    format!(
        "# soak launcher allowlist\n\
         TRAJECTDB_SOAK_ALLOWED_PROJECTS=\"{projects}\"\n\
         export TRAJECTDB_SOAK_REQUIRED_LABEL={LABEL_KEY}={LABEL_VALUE}\n\
         TRAJECTDB_SOAK_ALLOWED_REGIONS='{REGION}'\n"
    )
}

struct Fixture {
    project: Option<&'static str>,
    subnet: Option<&'static str>,
    tags: Option<&'static str>,
    zone: &'static str,
    config: Option<String>,
    env: Vec<(&'static str, String)>,
    label_value: &'static str,
    subnet_region: &'static str,
    firewall: String,
}

struct Run {
    out: Output,
    calls: Vec<String>,
}

impl Run {
    fn describe(&self) -> String {
        format!(
            "status {}\n--- stdout ---\n{}\n--- stderr ---\n{}\n--- gcloud calls ---\n{}",
            self.out.status,
            text(&self.out.stdout),
            text(&self.out.stderr),
            self.calls.join("\n")
        )
    }

    fn create_call(&self) -> Option<&String> {
        self.calls
            .iter()
            .find(|call| call.starts_with("compute instances create "))
    }

    fn assert_refused(&self, message: &str) {
        assert!(!self.out.status.success(), "{}", self.describe());
        assert!(
            text(&self.out.stderr).contains(message),
            "expected {message:?} on stderr\n{}",
            self.describe()
        );
        assert!(
            self.create_call().is_none(),
            "a refused run must not create a VM\n{}",
            self.describe()
        );
    }
}

impl Fixture {
    /// Every check passes: an allowlisted, labelled project, a subnet in the zone's region, and
    /// a deny-all rule for the tag that only the IAP tcp:22 allow outranks.
    fn passing() -> Self {
        Fixture {
            project: Some(PROJECT),
            subnet: Some(SUBNET),
            tags: Some(TAG),
            zone: ZONE,
            config: Some(operator_config("soak-allowed, soak-second")),
            env: Vec::new(),
            label_value: LABEL_VALUE,
            subnet_region: REGION,
            firewall: rules(&[
                iap_allow(900, r#""22""#),
                deny_all(910, NETWORK, TAG),
                allow_web_other_tag(100),
                allow_internal(65534),
            ]),
        }
    }

    fn run(&self) -> Run {
        let dir = scratch();
        let root = &dir.0;
        let bash = bash();
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        write_stub(&bin.join("gcloud"), &bash);

        let home = root.join("home");
        let config_home = root.join("config");
        fs::create_dir_all(home.as_path()).unwrap();
        fs::create_dir_all(config_home.join("trajectdb")).unwrap();
        if let Some(config) = &self.config {
            fs::write(config_home.join("trajectdb/soak.env"), config).unwrap();
        }
        let firewall = root.join("firewall.json");
        fs::write(firewall.as_path(), self.firewall.as_bytes()).unwrap();
        let log = root.join("gcloud.log");

        let mut args: Vec<&str> = Vec::new();
        if let Some(project) = self.project {
            args.push("--project");
            args.push(project);
        }
        if let Some(subnet) = self.subnet {
            args.push("--subnet");
            args.push(subnet);
        }
        if let Some(tags) = self.tags {
            args.push("--tags");
            args.push(tags);
        }
        args.push("--zone");
        args.push(self.zone);

        let inherited = std::env::var_os("PATH").unwrap_or_default();
        let path =
            std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&inherited)))
                .unwrap();
        let mut cmd = Command::new(bash.as_path());
        cmd.arg(repo().join("scripts/run_72h_soak_gcp.sh"))
            .args(args)
            .env_clear()
            .env("PATH", path)
            .env("HOME", home.as_os_str())
            .env("XDG_CONFIG_HOME", config_home.as_os_str())
            .env("STUB_LOG", log.as_os_str())
            .env("STUB_LABEL_KEY", LABEL_KEY)
            .env("STUB_LABEL_VALUE", self.label_value)
            .env("STUB_SUBNET_REGION", self.subnet_region)
            .env("STUB_NETWORK", NETWORK)
            .env("STUB_FIREWALL_JSON", firewall.as_os_str());
        for (key, value) in &self.env {
            cmd.env(key, value);
        }
        let out = cmd.output().expect("run scripts/run_72h_soak_gcp.sh");
        let calls = fs::read_to_string(log.as_path())
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect();
        Run { out, calls }
    }
}

fn assert_isolated_create(run: &Run) {
    assert!(run.out.status.success(), "{}", run.describe());
    let create = run
        .create_call()
        .unwrap_or_else(|| panic!("no VM create call\n{}", run.describe()));
    let tokens: Vec<&str> = create.split_whitespace().collect();
    let zone = format!("--zone={ZONE}");
    let subnet = format!("--subnet={SUBNET}");
    let tags = format!("--tags={TAG}");
    for wanted in [
        "--no-service-account",
        "--no-scopes",
        "--no-address",
        "--project",
        PROJECT,
        zone.as_str(),
        subnet.as_str(),
        tags.as_str(),
    ] {
        assert!(
            tokens.contains(&wanted),
            "create call lacks {wanted:?}: {create}\n{}",
            run.describe()
        );
    }
    for check in [
        "projects describe ",
        "compute networks subnets describe ",
        "compute firewall-rules list ",
    ] {
        let at = run.calls.iter().position(|call| call.starts_with(check));
        let create_at = run.calls.iter().position(|call| call == create);
        assert!(
            at.is_some() && at < create_at,
            "the {check:?} query must run before the VM is created\n{}",
            run.describe()
        );
    }
}

#[test]
fn accepts_allowlisted_labelled_project_and_creates_an_isolated_vm() {
    let run = Fixture::passing().run();
    assert_isolated_create(&run);
    assert!(
        run.calls
            .iter()
            .any(|call| call.contains(&format!("--format=value(labels.{LABEL_KEY})"))),
        "the label query must ask for the configured key\n{}",
        run.describe()
    );
}

#[test]
fn accepts_operator_settings_from_the_environment() {
    let run = Fixture {
        config: None,
        env: vec![
            ("TRAJECTDB_SOAK_ALLOWED_PROJECTS", PROJECT.to_owned()),
            (
                "TRAJECTDB_SOAK_REQUIRED_LABEL",
                format!("{LABEL_KEY}={LABEL_VALUE}"),
            ),
            ("TRAJECTDB_SOAK_ALLOWED_REGIONS", REGION.to_owned()),
        ],
        ..Fixture::passing()
    }
    .run();
    assert_isolated_create(&run);
}

#[test]
fn refuses_an_empty_project_without_calling_gcloud() {
    let run = Fixture {
        project: None,
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("--project <gcp-project>");
    assert!(run.calls.is_empty(), "{}", run.describe());
}

#[test]
fn refuses_a_project_not_on_the_allowlist() {
    let run = Fixture {
        project: Some(OTHER_PROJECT),
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("is not on the soak project allowlist");
    assert!(run.calls.is_empty(), "{}", run.describe());
}

#[test]
fn refuses_an_allowlisted_project_without_the_staging_label() {
    for label in ["", "production"] {
        let run = Fixture {
            label_value: label,
            ..Fixture::passing()
        }
        .run();
        run.assert_refused("does not carry the required staging label");
    }
}

#[test]
fn refuses_a_production_named_project_even_when_allowlisted() {
    let run = Fixture {
        project: Some("soak-prod-east"),
        config: Some(operator_config("soak-prod-east")),
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("production-named project");
}

#[test]
fn refuses_without_operator_configuration() {
    let run = Fixture {
        config: None,
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("must all be set");
    assert!(run.calls.is_empty(), "{}", run.describe());
}

#[test]
fn refuses_a_missing_subnet_or_missing_tags() {
    let run = Fixture {
        subnet: None,
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("--subnet <vpc-subnet>");
    let run = Fixture {
        tags: None,
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("--tags <net-tags>");
}

#[test]
fn refuses_a_subnet_in_another_region() {
    let run = Fixture {
        subnet_region: "europe-west1",
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("was not found in region us-central1");
}

#[test]
fn refuses_a_zone_outside_the_allowed_regions() {
    let run = Fixture {
        zone: "europe-west1-b",
        subnet_region: "europe-west1",
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("is not on the soak region allowlist");
}

#[test]
fn refuses_a_tag_with_no_deny_all_rule() {
    for firewall in [
        // The deny-all rule targets a different tag.
        rules(&[iap_allow(900, r#""22""#), deny_all(910, NETWORK, "other-tag")]),
        // The deny-all rule sits on a different VPC network.
        rules(&[iap_allow(900, r#""22""#), deny_all(910, OTHER_NETWORK, TAG)]),
        // No deny rule at all.
        rules(&[allow_internal(65534)]),
    ] {
        let run = Fixture {
            firewall,
            ..Fixture::passing()
        }
        .run();
        run.assert_refused("Firewall check failed");
        assert!(
            text(&run.out.stderr).contains("denies all protocols from 0.0.0.0/0"),
            "{}",
            run.describe()
        );
    }
}

#[test]
fn refuses_a_deny_rule_that_loses_priority_to_an_allow_rule() {
    let run = Fixture {
        firewall: rules(&[allow_internal(800), deny_all(910, NETWORK, TAG)]),
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("Firewall check failed");
    assert!(
        text(&run.out.stderr).contains("allow-internal"),
        "the refusal must name the outranking rule\n{}",
        run.describe()
    );
}

#[test]
fn iap_exemption_covers_only_tcp_22() {
    // The IAP source range on more ports than tcp:22 is not exempt.
    let run = Fixture {
        firewall: rules(&[
            iap_allow(900, r#""22","3389""#),
            deny_all(910, NETWORK, TAG),
        ]),
        ..Fixture::passing()
    }
    .run();
    run.assert_refused("allow-iap");
}

#[test]
fn script_names_no_project_or_network_and_keeps_the_prod_refusal() {
    let script = fs::read_to_string(repo().join("scripts/run_72h_soak_gcp.sh")).unwrap();
    for default in ["TRAJECTDB_SOAK_SUBNET:-}", "TRAJECTDB_SOAK_TAGS:-}"] {
        assert!(
            script.contains(default),
            "subnet and tags must have no default value ({default})"
        );
    }
    assert!(script.contains("*prod*"), "the production-name refusal must stay");
    assert!(
        script.contains("--no-service-account --no-scopes --no-address"),
        "the VM must be created without a service account, scopes or external address"
    );
}

#[test]
fn stub_rejects_unexpected_calls() {
    // Guards the stub itself: a launcher call the stub does not model must fail the run.
    let dir = scratch();
    let stub = dir.0.join("gcloud");
    write_stub(&stub, &bash());
    let out = Command::new(stub.as_os_str())
        .args(["compute", "instances", "delete", "x"])
        .env("STUB_LOG", dir.0.join("log"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));
    assert!(dir.0.join("log").exists());
}
