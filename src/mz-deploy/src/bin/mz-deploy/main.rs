// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Binary entry point for `mz-deploy`.
//!
//! Parses CLI arguments via `clap`, loads project and profile configuration,
//! and dispatches to the appropriate command in [`mz_deploy::cli`].

use clap::CommandFactory;
use clap::{Parser, Subcommand};
use mz_build_info::{BuildInfo, build_info};
use mz_deploy::cli;
use mz_deploy::cli::CliError;
use mz_deploy::cli::commands::delete;
use mz_deploy::cli::commands::new_project::ScaffoldOpts;
use mz_deploy::config::Settings;
use mz_deploy::log;
use std::path::PathBuf;
use std::sync::LazyLock;

/// Output format for command results.
#[derive(Debug, Clone, Copy, Default, clap::ValueEnum)]
enum OutputFormat {
    #[default]
    Text,
    Json,
}

const BUILD_INFO: BuildInfo = build_info!();
static VERSION: LazyLock<String> = LazyLock::new(|| BUILD_INFO.human_version(None));

// Clap 4's derive API doesn't support subcommand grouping natively.
// We work around this by hiding all subcommands from the auto-generated flat
// list (`#[command(hide = true)]` on each variant) and rendering our own
// grouped listing via `after_help`. The custom `help_template` on `Args`
// replaces the default `{subcommands}` section with `{after-help}` so the
// grouped text appears where the command list normally would.
const GROUPED_HELP: &str = "\
Getting started:
  new                  Create a new mz-deploy project
  init                 Initialize current directory as an mz-deploy project
  profile              Manage the project's default profile (list/set/current)
  setup                Initialize deployment tracking database and tables
  debug                Test database connection and display environment information

Develop:
  compile              Compile and validate SQL without connecting to database
  clean                Delete the project's target/ build directory
  test                 Run SQL unit tests defined in test files
  explain              Show the EXPLAIN plan for a materialized view or index
  dev                  Iterate on your dirty views in a per-developer overlay
  lsp                  Start Language Server Protocol server for editor integration
  sql                  Launch an interactive psql session using the active profile
  mcp                  Connect an AI agent to Materialize's developer MCP server

Infrastructure:
  lock                 Generate types.lock file with external dependency schemas
  apply                Apply infrastructure objects to Materialize (Terraform-like)
  delete               Delete an object from Materialize and remove its project file

Deploy:
  stage                Create a staging deployment for testing changes
  wait                 Wait for staging deployment clusters to be hydrated and ready
  promote              Promote a staging deployment to production
  abort                Clean up a staging deployment by dropping all resources
  describe             Show detailed information about a specific deployment
  list                 List all active staging deployments
  log                  Show history of promoted deployments

See 'mz-deploy help <command>' for detailed usage guides.";

/// Materialize deployment tool
#[derive(Parser, Debug)]
#[command(name = "mz-deploy", version = VERSION.as_str())]
#[command(about = "Safe, testable deployments for Materialize")]
#[command(disable_help_subcommand = true)]
#[command(override_usage = "mz-deploy [OPTIONS] <COMMAND>")]
#[command(after_help = GROUPED_HELP)]
#[command(subcommand_required = true, arg_required_else_help = true)]
#[command(help_template = "\
{about}

{usage-heading} {usage}

{all-args}
{after-help}")]
struct Args {
    #[command(flatten)]
    global: GlobalArgs,

    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args, Debug)]
struct GlobalArgs {
    /// Path to the project root directory containing database schemas
    #[arg(short, long, default_value = ".", global = true, value_hint = clap::ValueHint::DirPath)]
    directory: PathBuf,

    /// Enable verbose output for debugging
    #[arg(short, long, global = true)]
    verbose: bool,

    /// Suppress informational output (info messages and command output)
    #[arg(short, long, global = true)]
    quiet: bool,

    /// Database connection profile to use (from profiles.toml)
    #[arg(short, long, global = true, env = "MZ_DEPLOY_PROFILE")]
    profile: Option<String>,

    /// Materialize Docker image to use for `test` and `explain`
    #[arg(long, value_name = "IMAGE", global = true)]
    docker_image: Option<String>,

    /// Directory to search for profiles.toml (default: ~/.mz)
    #[arg(
        long,
        value_name = "DIR",
        global = true,
        env = "MZ_DEPLOY_PROFILES_DIR",
        value_hint = clap::ValueHint::DirPath,
    )]
    profiles_dir: Option<PathBuf>,

    /// Output format (text or json)
    #[arg(long, global = true, default_value = "text")]
    output: OutputFormat,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Compile and validate SQL without connecting to database
    ///
    /// Parses all SQL files, validates dependencies, and type-checks SQL
    /// locally. This is useful for local development and CI/CD pipelines
    /// to catch errors before deployment.
    ///
    /// Checks every profile in project.toml, and that objects with profile
    /// variants have the same columns in each. Pass --profile to check one.
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help compile' for a detailed usage guide."
    )]
    Compile {},

    /// Delete the project's target/ build directory
    ///
    /// Removes all locally cached build artifacts (the project's `target/`
    /// directory). The next `compile`, `test`, or `apply` will rebuild
    /// from scratch. Safe to run at any time; does not touch the
    /// Materialize region.
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help clean' for a detailed usage guide."
    )]
    Clean,

    /// Show the EXPLAIN plan for a materialized view or index
    ///
    /// Compiles the project, stages the target object's dependencies in an
    /// ephemeral Materialize Docker container, creates the target, and runs
    /// EXPLAIN to show the query plan. Requires Docker to be running.
    ///
    /// All objects are created on the `quickstart` cluster regardless of
    /// what cluster is specified in the project.
    ///
    /// Examples:
    ///   mz-deploy explain materialize.public.my_view
    ///   mz-deploy explain materialize.public.my_view#my_index
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help explain' for a detailed usage guide."
    )]
    Explain {
        /// Fully qualified object path: database.schema.object[#index_name]
        target: String,
        /// Path to a JSON file of `{ "<abs-path>": "<contents>", ... }` whose
        /// entries override the on-disk project files during compilation.
        /// Used by the VSCode extension to surface unsaved buffers without
        /// forcing a save. Hidden because it's an editor-integration affordance.
        #[arg(long, value_name = "FILE", value_hint = clap::ValueHint::FilePath, hide = true)]
        overlay: Option<PathBuf>,
    },

    /// Apply infrastructure objects to Materialize (Terraform-like)
    ///
    /// Declarative, diff-based, idempotent management of infrastructure objects.
    /// Without a subcommand, applies all types in dependency order:
    /// clusters → roles → network-policies → secrets → connections → sources → tables.
    ///
    /// Subcommands:
    ///   clusters          Apply cluster definitions from clusters/ directory
    ///   roles             Apply role definitions from roles/ directory
    ///   network-policies  Apply network policy definitions from network-policies/ directory
    ///   secrets           Apply secret definitions from the project
    ///   connections  Apply connection definitions from the project
    ///   sources      Apply source definitions from the project
    ///   tables       Apply table definitions from the project
    ///
    /// Examples:
    ///   mz-deploy apply                           # Apply all infrastructure
    ///   mz-deploy apply --skip-secrets            # Skip secrets
    ///   mz-deploy apply --dry-run                 # Preview SQL
    ///   mz-deploy apply clusters                  # Apply cluster definitions only
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help apply' for a detailed usage guide."
    )]
    Apply {
        /// Skip applying secrets (for users without secret access)
        #[arg(long)]
        skip_secrets: bool,

        /// Preview what would be applied without executing any changes.
        /// Shows the SQL statements that would be run.
        /// Combine with --output json for machine-readable output.
        #[arg(long)]
        dry_run: bool,

        #[command(subcommand)]
        subcommand: Option<ApplyCommand>,
    },

    /// Promote a staging deployment to production
    ///
    /// Atomically swaps a staging deployment into production using ALTER SWAP.
    /// Before promoting, verifies that all staging clusters are fully hydrated
    /// and caught up (unless --no-ready-check is specified).
    ///
    /// Examples:
    ///   mz-deploy promote abc123                    # Promote staging deployment
    ///   mz-deploy promote abc123 --no-ready-check    # Skip hydration check
    ///   mz-deploy promote abc123 --allowed-lag 600  # Allow up to 10 min lag
    #[command(
        hide = true,
        name = "promote",
        after_help = "Run 'mz-deploy help promote' for a detailed usage guide."
    )]
    Promote {
        /// Staging deployment ID to promote to production
        ///
        /// The deployment ID was assigned when running 'mz-deploy stage'. You can
        /// find active deployments with 'mz-deploy list'.
        #[arg(value_name = "DEPLOY_ID")]
        deploy_id: String,

        /// Skip conflict detection when promoting
        ///
        /// Normally, deploy checks if production schemas were modified after the
        /// staging deployment was created. This flag bypasses that safety check,
        /// which may overwrite recent production changes.
        #[arg(long)]
        force: bool,

        /// Skip the readiness check before promoting
        ///
        /// By default, deploy verifies all staging clusters are hydrated and caught
        /// up before promoting. Use this flag to skip that check and promote
        /// immediately, which may result in stale data being served briefly.
        #[arg(long)]
        no_ready_check: bool,

        /// Maximum lag threshold in seconds for readiness check
        ///
        /// During the readiness check, clusters with wallclock lag exceeding this
        /// threshold are marked as "lagging" and will block promotion. Lag measures
        /// how far behind real-time the materialized data is. Default: 300 (5 min).
        #[arg(long, value_name = "SECONDS", default_value = "300")]
        allowed_lag: i64,

        /// Preview the deployment plan without executing any changes.
        /// Shows what would be swapped, created, repointed, and dropped.
        /// Combine with --output json for machine-readable output.
        #[arg(long)]
        dry_run: bool,
    },

    /// Create a staging deployment for testing changes
    ///
    /// Deploys schemas and objects to staging with suffixed names (e.g., 'public_abc123').
    /// This allows testing changes in isolation before promoting to production.
    /// Staging deployments can be listed with 'list' and promoted with 'promote'.
    ///
    /// Example:
    ///   mz-deploy stage                    # Use random deploy ID
    ///   mz-deploy stage --deploy-id abc123 # Use custom deploy ID
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help stage' for a detailed usage guide."
    )]
    Stage {
        /// Deploy ID for this staging deployment (default: git SHA prefix, or random 7-char hex)
        ///
        /// The deploy ID will be used as a suffix for schemas and clusters.
        /// Must contain only alphanumeric characters, hyphens, and underscores.
        #[arg(long, value_name = "DEPLOY_ID")]
        deploy_id: Option<String>,

        /// Allow staging with uncommitted git changes
        #[arg(long)]
        allow_dirty: bool,

        /// Skip automatic rollback on failure (leaves resources for debugging)
        #[arg(long)]
        no_rollback: bool,

        /// Preview what would be deployed without executing any changes.
        /// Shows the staging resources that would be created.
        /// Add --output json for machine-readable output.
        #[arg(long)]
        dry_run: bool,

        /// Force these schemas to redeploy even if unchanged.
        ///
        /// Each value must be a fully qualified `database.schema`. Repeatable,
        /// and accepts a comma-separated list. Mutually exclusive with
        /// --redeploy-all.
        #[arg(
            long,
            value_name = "SCHEMA",
            action = clap::ArgAction::Append,
            value_delimiter = ',',
            conflicts_with = "redeploy_all"
        )]
        redeploy_schema: Vec<String>,

        /// Redeploy all schemas, ignoring change detection.
        ///
        /// Mutually exclusive with --redeploy-schema.
        #[arg(long, conflicts_with = "redeploy_schema")]
        redeploy_all: bool,
    },

    /// Initialize deployment tracking database and tables
    ///
    /// Creates the `_mz_deploy` database and all tracking tables used by
    /// stage, promote, list, describe, and log commands. This is idempotent —
    /// running it multiple times is safe.
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help setup' for a detailed usage guide."
    )]
    Setup {
        /// Size for the `_mz_deploy_server` cluster.
        #[arg(long, value_name = "SIZE", default_value = "25cc")]
        cluster_size: String,
    },

    /// Test database connection and display environment information
    ///
    /// Connects to Materialize using the specified profile and displays version,
    /// environment ID, and current role. Useful for verifying connectivity and
    /// configuration before running deployments.
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help debug' for a detailed usage guide."
    )]
    Debug,

    /// Launch an interactive psql session using the active profile
    ///
    /// Starts psql with the current profile's host, user, password, SSL mode,
    /// and session options. Trailing args are forwarded to psql unchanged.
    ///
    /// Examples:
    ///   mz-deploy sql
    ///   mz-deploy sql -- -c "SELECT 1"
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help sql' for a detailed usage guide."
    )]
    Sql {
        /// Arguments forwarded to psql (flags, SQL via -c, etc.).
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        psql_args: Vec<String>,
    },

    /// Connect an AI agent to Materialize's developer MCP server
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help mcp' for a detailed usage guide."
    )]
    Mcp,

    /// Show detailed information about a specific deployment
    ///
    /// Displays comprehensive information about a deployment including metadata
    /// (who deployed, when, git commit) and all objects with their hashes.
    /// Use `mz-deploy log` to find deployment IDs.
    ///
    /// Example:
    ///   mz-deploy describe abc123
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help describe' for a detailed usage guide."
    )]
    Describe {
        /// Deployment ID to describe
        #[arg(value_name = "DEPLOY_ID")]
        deploy_id: String,
    },

    /// Iterate on your dirty views in a per-developer overlay
    ///
    /// `dev` is the inner-loop command. It rebuilds a throwaway overlay
    /// database containing only the views and materialized views you've
    /// changed since the last promoted production deployment, and points
    /// every overlay materialized view and index at the dev cluster you
    /// pass as CLUSTER. Unchanged references resolve to production, so you
    /// can validate a change against real production data without staging
    /// a full deployment. The overlay is drop-and-rebuilt on every run.
    ///
    /// CLUSTER is required for any rebuild and may be omitted only with
    /// `--down`. `dev` refuses to proceed if CLUSTER hosts a promoted
    /// production deployment.
    ///
    /// Examples:
    ///   mz-deploy dev quickstart_dev            Rebuild on `quickstart_dev`
    ///   mz-deploy dev quickstart_dev --dry-run  Show the plan; touch nothing
    ///   mz-deploy dev --down                    Tear down the overlay
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help dev' for a detailed usage guide."
    )]
    Dev {
        /// Cluster every overlay materialized view and index runs on. Required
        /// unless `--down`. Must not host a promoted production deployment.
        #[arg(value_name = "CLUSTER", required_unless_present = "down")]
        cluster: Option<String>,

        /// Drop every overlay database for this profile + project and exit.
        /// Safe to run even when no overlay exists.
        #[arg(long)]
        down: bool,

        /// Print the dirty schemas and target overlay databases without
        /// issuing any DDL.
        #[arg(long)]
        dry_run: bool,
    },

    /// Generate types.lock file with external dependency schemas
    ///
    /// Queries the database for schema information about external dependencies
    /// (tables/views not managed by this project but referenced in SQL). This
    /// creates a types.lock file used for offline type checking.
    #[command(
        hide = true,
        name = "lock",
        after_help = "Run 'mz-deploy help lock' for a detailed usage guide."
    )]
    Lock,

    /// Run SQL unit tests defined in test files
    ///
    /// Executes all test files in the project against a temporary Materialize
    /// Docker container. Tests validate SQL logic without affecting production.
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help test' for a detailed usage guide."
    )]
    Test {
        /// Filter which tests to run (e.g. "db.schema.object#test_name", supports trailing *)
        filter: Option<String>,
        /// Write test results to a JUnit XML file
        #[arg(long, value_name = "FILE", value_hint = clap::ValueHint::FilePath)]
        junit_xml: Option<PathBuf>,
        /// Path to a JSON file of `{ "<abs-path>": "<contents>", ... }` whose
        /// entries override the on-disk project files during compilation.
        /// Used by the VSCode extension to surface unsaved buffers without
        /// forcing a save. Hidden because it's an editor-integration affordance.
        #[arg(long, value_name = "FILE", value_hint = clap::ValueHint::FilePath, hide = true)]
        overlay: Option<PathBuf>,
        /// Run tests against the profile's Materialize region instead of
        /// spinning up a local Docker container. Use this when Docker isn't
        /// available. Tests still run in isolation: each one builds its inputs
        /// as temporary objects that are discarded when it finishes.
        #[arg(long, hide = true)]
        no_docker: bool,
    },

    /// Clean up a staging deployment by dropping all resources
    ///
    /// Removes staging schemas, clusters, and deployment tracking records for
    /// the specified deploy ID. This is the equivalent of 'git branch -D' for
    /// staging deployments.
    ///
    /// Example:
    ///   mz-deploy abort abc123
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help abort' for a detailed usage guide."
    )]
    Abort {
        /// Staging deploy ID to remove
        #[arg(value_name = "DEPLOY_ID")]
        deploy_id: String,
    },

    /// List all active staging deployments
    ///
    /// Shows staging environments that have been deployed but not yet promoted,
    /// similar to 'git branch'. For each deployment, displays:
    /// - Deployment ID and who created it
    /// - Git commit (if available)
    /// - Cluster readiness status (ready, hydrating, lagging, or failing)
    /// - Schemas included in the deployment
    ///
    /// Example:
    ///   mz-deploy list                         # List with default lag threshold
    ///   mz-deploy list --allowed-lag 60        # Stricter lag threshold
    #[command(
        hide = true,
        name = "list",
        after_help = "Run 'mz-deploy help list' for a detailed usage guide."
    )]
    List {
        /// Maximum lag threshold in seconds for cluster status
        ///
        /// Clusters with wallclock lag exceeding this threshold are shown as
        /// "lagging" instead of "ready". Lag measures how far behind real-time
        /// the materialized data is. Default: 300 (5 min).
        #[arg(long, value_name = "SECONDS", default_value = "300")]
        allowed_lag: i64,
    },

    /// Show history of promoted deployments
    ///
    /// Displays a chronological log of deployments that have been promoted to
    /// production, similar to 'git log'. Each entry shows the deploy ID,
    /// who promoted it, when, and which schemas were included.
    ///
    /// Example:
    ///   mz-deploy log --limit 10
    #[command(
        hide = true,
        name = "log",
        after_help = "Run 'mz-deploy help log' for a detailed usage guide."
    )]
    Log {
        /// Maximum number of deployments to show (default: unlimited)
        #[arg(short, long, value_name = "N")]
        limit: Option<usize>,
    },

    /// Create a new mz-deploy project
    ///
    /// Scaffolds a project directory with the required structure including
    /// project.toml, models/, clusters/, and roles/ directories.
    /// Initializes a git repository unless --no-git is specified.
    ///
    /// Example:
    ///   mz-deploy new my-project
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help new' for a detailed usage guide."
    )]
    New {
        /// Name of the project directory to create
        #[arg(value_name = "NAME")]
        name: String,

        /// Skip git repository initialization
        #[arg(long)]
        no_git: bool,
    },

    /// Initialize current directory as an mz-deploy project
    ///
    /// Scaffolds the current directory with the required structure for mz-deploy,
    /// similar to `new` but without creating a new directory. Derives the project
    /// name from the current directory name.
    ///
    /// Example:
    ///   mkdir my-project && cd my-project && mz-deploy init
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help init' for a detailed usage guide."
    )]
    Init {
        /// Skip git repository initialization
        #[arg(long)]
        no_git: bool,
    },

    /// Manage the project's default profile.
    ///
    /// Use `list` to see every profile defined in `profiles.toml`, `set` to
    /// record a default for this checkout, or `current` to see which profile
    /// would be used and where it was resolved from.
    #[command(
        subcommand_required = true,
        arg_required_else_help = true,
        after_help = "Run 'mz-deploy help profile' for a detailed usage guide."
    )]
    Profile {
        #[command(subcommand)]
        subcommand: ProfileCommand,
    },

    /// Wait for staging deployment clusters to be hydrated and ready
    ///
    /// Monitors cluster hydration status with a live dashboard showing progress for
    /// each cluster. A cluster is considered "ready" when:
    /// - All objects are fully hydrated (materialized)
    /// - Wallclock lag is within the --allowed-lag threshold
    /// - At least one healthy replica exists (not OOM-looping)
    ///
    /// Status indicators:
    /// - ready: Fully hydrated and caught up
    /// - hydrating: Objects still being materialized
    /// - lagging: Hydrated but lag exceeds threshold
    /// - failing: No replicas or all replicas OOM-looping
    ///
    /// Examples:
    ///   mz-deploy wait abc123                     # Wait with live tracking
    ///   mz-deploy wait abc123 --once              # Check once and exit
    ///   mz-deploy wait abc123 --timeout 300       # Wait up to 5 minutes
    ///   mz-deploy wait abc123 --allowed-lag 60    # Require lag under 1 min
    #[command(
        hide = true,
        name = "wait",
        after_help = "Run 'mz-deploy help wait' for a detailed usage guide."
    )]
    Wait {
        /// Staging deployment ID to monitor
        #[arg(value_name = "DEPLOY_ID")]
        name: String,

        /// Check status once and exit instead of continuous monitoring
        ///
        /// Takes a point-in-time snapshot of cluster status and exits immediately.
        /// Returns success (exit 0) only if all clusters are ready.
        #[arg(long)]
        once: bool,

        /// Maximum time to wait in seconds before timing out
        ///
        /// If clusters don't become ready within this duration, the command exits
        /// with an error. By default, waits indefinitely.
        #[arg(long, value_name = "SECONDS")]
        timeout: Option<u64>,

        /// Maximum lag threshold in seconds for "ready" status
        ///
        /// Clusters with wallclock lag exceeding this threshold are marked as
        /// "lagging" and not considered ready. Lag measures how far behind
        /// real-time the materialized data is. Default: 300 (5 min).
        #[arg(long, value_name = "SECONDS", default_value = "300")]
        allowed_lag: i64,
    },

    /// Delete an object from Materialize and remove its project file
    ///
    /// Drops the specified object without CASCADE. If the object has
    /// dependents, the drop will fail with an error listing them.
    /// Requires confirmation unless --yes is passed.
    ///
    /// Examples:
    ///   mz-deploy delete cluster analytics
    ///   mz-deploy delete connection mydb.public.pg_conn
    ///   mz-deploy delete table mydb.public.users --yes
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help delete' for a detailed usage guide."
    )]
    Delete {
        /// Skip confirmation prompt. Required when using --output json
        #[arg(short = 'y', long)]
        yes: bool,

        #[command(subcommand)]
        subcommand: DeleteCommand,
    },

    /// Start Language Server Protocol server for editor integration
    ///
    /// Runs an LSP server over stdio that provides go-to-definition and
    /// parse error diagnostics for .sql files in the project. Configure
    /// your editor to run `mz-deploy lsp` as the language server for SQL files.
    #[command(
        hide = true,
        after_help = "Run 'mz-deploy help lsp' for a detailed usage guide."
    )]
    Lsp,

    /// Generate shell completions
    #[command(hide = true)]
    Completions {
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },

    /// Show detailed usage guide for a command. Useful for LLM coding agents
    ///
    /// Prints extended documentation including behavior notes, examples,
    /// error recovery guidance, and related commands. Use --all to print
    /// the complete reference for all commands.
    #[command(hide = true)]
    Help {
        /// Command name to show help for
        #[arg(value_name = "COMMAND")]
        command: Option<String>,

        /// Print all command guides (for LLM ingestion)
        #[arg(long)]
        all: bool,
    },
}

#[derive(Subcommand, Debug)]
enum ProfileCommand {
    /// List profiles defined in `profiles.toml` and mark the active one.
    List,
    /// Record the project's default profile for this checkout.
    ///
    /// The named profile must exist in `profiles.toml`. The setting is
    /// local to your checkout — other developers can pick their own
    /// default without affecting you.
    Set {
        /// Profile name to record as the project default.
        name: String,
    },
    /// Print the resolved profile for this project and where it came from.
    Current,
}

#[derive(Subcommand, Debug)]
enum ApplyCommand {
    /// Apply cluster definitions from clusters/ directory
    ///
    /// Converges the live Materialize state to match the cluster definitions.
    /// Creates clusters that don't exist and alters ones whose configuration
    /// has drifted. Grants and comments are applied idempotently.
    ///
    /// Example:
    ///   mz-deploy apply clusters
    #[command(after_help = "Run 'mz-deploy help apply-clusters' for a detailed usage guide.")]
    Clusters,
    /// Apply role definitions from roles/ directory
    ///
    /// Converges the live Materialize state to match the role definitions.
    /// Creates roles that don't exist, then applies ALTER ROLE, GRANT ROLE,
    /// and COMMENT statements idempotently.
    ///
    /// Example:
    ///   mz-deploy apply roles
    #[command(after_help = "Run 'mz-deploy help apply-roles' for a detailed usage guide.")]
    Roles,
    /// Apply network policy definitions from network-policies/ directory
    ///
    /// Converges the live Materialize state to match the network policy definitions.
    /// Creates policies that don't exist and alters ones whose rules have changed.
    /// Grants and comments are applied idempotently.
    ///
    /// Example:
    ///   mz-deploy apply network-policies
    #[command(
        after_help = "Run 'mz-deploy help apply-network-policies' for a detailed usage guide."
    )]
    NetworkPolicies,
    /// Apply secret definitions from the project
    ///
    /// Creates missing secrets and updates existing ones to match the project
    /// definitions. For each secret, executes CREATE SECRET IF NOT EXISTS
    /// followed by ALTER SECRET to ensure the value is current.
    ///
    /// Example:
    ///   mz-deploy apply secrets
    #[command(after_help = "Run 'mz-deploy help apply-secrets' for a detailed usage guide.")]
    Secrets,
    /// Apply connection definitions from the project
    ///
    /// Creates missing connections and reconciles existing ones whose
    /// configuration has drifted. Grants and comments are applied idempotently.
    ///
    /// Example:
    ///   mz-deploy apply connections
    #[command(after_help = "Run 'mz-deploy help apply-connections' for a detailed usage guide.")]
    Connections,
    /// Apply source definitions from the project
    ///
    /// Creates sources that don't exist in the database. Existing sources
    /// are skipped (idempotent).
    ///
    /// Example:
    ///   mz-deploy apply sources
    #[command(after_help = "Run 'mz-deploy help apply-sources' for a detailed usage guide.")]
    Sources,
    /// Apply table definitions from the project
    ///
    /// Creates tables that don't exist in the database. Existing tables
    /// are skipped (idempotent).
    ///
    /// Example:
    ///   mz-deploy apply tables
    #[command(after_help = "Run 'mz-deploy help apply-tables' for a detailed usage guide.")]
    Tables,
}

#[derive(Subcommand, Debug)]
enum DeleteCommand {
    /// Delete a cluster
    Cluster {
        /// Cluster name
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Delete a connection
    Connection {
        /// Fully-qualified connection name (database.schema.name)
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Delete a network policy
    NetworkPolicy {
        /// Network policy name
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Delete a role
    Role {
        /// Role name
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Delete a secret
    Secret {
        /// Fully-qualified secret name (database.schema.name)
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Delete a source
    Source {
        /// Fully-qualified source name (database.schema.name)
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Delete a table
    Table {
        /// Fully-qualified table name (database.schema.name)
        #[arg(value_name = "NAME")]
        name: String,
    },
}

#[tokio::main]
async fn main() {
    let args = Args::parse();

    log::set_verbose(args.global.verbose);
    log::set_quiet(args.global.quiet);
    log::set_json_output(matches!(args.global.output, OutputFormat::Json));

    if let Err(e) = run(args).await {
        if log::json_output_enabled() {
            let error_json = serde_json::json!({
                "error": e.to_string(),
            });
            log::output_json(&error_json);
            std::process::exit(1);
        } else {
            cli::display_error(&e);
        }
    }
}

async fn run(args: Args) -> Result<(), CliError> {
    let Args { global, command } = args;
    let load_settings = |needs_connection| {
        Settings::load(
            global.directory.clone(),
            global.profile.as_deref(),
            global.docker_image.as_deref(),
            needs_connection,
            global.profiles_dir.as_deref(),
        )
        .map_err(CliError::Config)
    };

    match command {
        Command::Completions { shell } => {
            clap_complete::generate(
                shell,
                &mut Args::command(),
                "mz-deploy",
                &mut std::io::stdout(),
            );
            Ok(())
        }
        Command::Help { command, all } => {
            if all {
                eprint!("{}", cli::extended_help::all_help());
            } else if let Some(cmd) = command {
                match cli::extended_help::help_for(&cmd) {
                    Some(text) => eprint!("{text}"),
                    None => {
                        cli::extended_help::print_unknown_command(&cmd);
                        std::process::exit(1);
                    }
                }
            } else {
                Args::command().print_help().unwrap();
            }
            Ok(())
        }
        Command::New { name, no_git } => {
            cli::commands::new_project::run(&name, ScaffoldOpts { init_git: !no_git })
        }
        Command::Init { no_git } => {
            cli::commands::new_project::init(ScaffoldOpts { init_git: !no_git })
        }
        Command::Profile { subcommand } => match subcommand {
            ProfileCommand::List => cli::commands::profile::list(
                &global.directory,
                global.profile.as_deref(),
                global.profiles_dir.as_deref(),
            ),
            ProfileCommand::Set { name } => cli::commands::profile::set(
                &global.directory,
                global.profiles_dir.as_deref(),
                &name,
            ),
            ProfileCommand::Current => {
                cli::commands::profile::current(&global.directory, global.profile.as_deref())
            }
        },
        Command::Lsp => mz_deploy::lsp::run(global.directory).await,
        Command::Mcp => {
            cli::commands::mcp::run(
                &global.directory,
                global.profile.as_deref(),
                global.profiles_dir.as_deref(),
            )
            .await
        }
        Command::Compile {} => {
            let settings = load_settings(false)?;
            if log::json_output_enabled() {
                return Err(CliError::Message(
                    "--output json is not supported for the 'compile' command".to_string(),
                ));
            }
            // An explicit profile (flag or environment variable) narrows the
            // check. The default from `.mzprofile` does not.
            if global.profile.is_some() {
                cli::commands::compile::run(&settings, true)
                    .await
                    .map(|_| ())
            } else {
                cli::commands::compile::run_all_profiles(&settings).await
            }
        }
        Command::Clean => {
            let settings = load_settings(false)?;
            cli::commands::clean::run(&settings)
        }
        Command::Explain { target, overlay } => {
            let settings = load_settings(false)?;
            cli::commands::explain::run(&settings, &target, overlay.as_deref()).await
        }
        Command::Apply {
            skip_secrets,
            dry_run,
            subcommand,
        } => {
            let settings = load_settings(true)?;
            let plan = match subcommand {
                Some(ApplyCommand::Clusters) => {
                    cli::commands::clusters::run(&settings, dry_run).await?
                }
                Some(ApplyCommand::Roles) => cli::commands::roles::run(&settings, dry_run).await?,
                Some(ApplyCommand::NetworkPolicies) => {
                    cli::commands::apply_network_policies::run(&settings, dry_run).await?
                }
                Some(ApplyCommand::Secrets) => {
                    cli::commands::apply_secrets::run(&settings, dry_run).await?
                }
                Some(ApplyCommand::Connections) => {
                    cli::commands::apply_connections::run(&settings, dry_run).await?
                }
                Some(ApplyCommand::Sources) => {
                    cli::commands::apply_sources::run(&settings, dry_run).await?
                }
                Some(ApplyCommand::Tables) => {
                    cli::commands::apply_tables::run(&settings, dry_run).await?
                }
                None => cli::commands::apply_all::run(&settings, skip_secrets, dry_run).await?,
            };
            log::output(&plan);
            Ok(())
        }
        Command::Promote {
            deploy_id,
            force,
            no_ready_check,
            allowed_lag,
            dry_run,
        } => {
            let settings = load_settings(true)?;
            if !no_ready_check && !dry_run {
                cli::commands::wait::run(&settings, &deploy_id, true, None, allowed_lag).await?;
            }
            cli::commands::promote::run(&settings, &deploy_id, force, dry_run).await
        }
        Command::Stage {
            deploy_id,
            allow_dirty,
            no_rollback,
            dry_run,
            redeploy_schema,
            redeploy_all,
        } => {
            let settings = load_settings(true)?;
            cli::commands::stage::run(
                &settings,
                deploy_id.as_deref(),
                allow_dirty,
                no_rollback,
                dry_run,
                &redeploy_schema,
                redeploy_all,
            )
            .await
        }
        Command::Dev {
            cluster,
            down,
            dry_run,
        } => {
            let settings = load_settings(true)?;
            cli::commands::dev::run(&settings, cluster, down, dry_run).await
        }
        Command::Setup { cluster_size } => {
            let settings = load_settings(true)?;
            cli::commands::setup::run(&settings, &cluster_size).await
        }
        Command::Debug => {
            let settings = load_settings(true)?;
            cli::commands::debug::run(&settings).await
        }
        Command::Sql { psql_args } => {
            let settings = load_settings(true)?;
            cli::commands::sql::run(&settings, psql_args)
        }
        Command::Describe { deploy_id } => {
            let settings = load_settings(true)?;
            cli::commands::describe::run(&settings, &deploy_id).await
        }
        Command::Lock => {
            let settings = load_settings(true)?;
            if log::json_output_enabled() {
                return Err(CliError::Message(
                    "--output json is not supported for the 'lock' command".to_string(),
                ));
            }
            cli::commands::lock::run(&settings).await
        }
        Command::Test {
            filter,
            junit_xml,
            overlay,
            no_docker,
        } => {
            // `--no-docker` connects to the profile's region, so it needs a
            // connection; the default Docker path supplies its own.
            let settings = load_settings(no_docker)?;
            if log::json_output_enabled() {
                return Err(CliError::Message(
                    "--output json is not supported for the 'test' command".to_string(),
                ));
            }
            cli::commands::test::run(
                &settings,
                filter.as_deref(),
                junit_xml.as_deref(),
                overlay.as_deref(),
                no_docker,
            )
            .await
        }
        Command::Abort { deploy_id } => {
            let settings = load_settings(true)?;
            cli::commands::abort::run(&settings, &deploy_id).await
        }
        Command::List { allowed_lag } => {
            let settings = load_settings(true)?;
            cli::commands::list::run(&settings, allowed_lag).await
        }
        Command::Log { limit } => {
            let settings = load_settings(true)?;
            cli::commands::log::run(&settings, limit).await
        }
        Command::Wait {
            name,
            once,
            timeout,
            allowed_lag,
        } => {
            let settings = load_settings(true)?;
            cli::commands::wait::run(&settings, &name, once, timeout, allowed_lag).await
        }
        Command::Delete { yes, subcommand } => {
            let settings = load_settings(true)?;
            let (kind, name) = match subcommand {
                DeleteCommand::Cluster { name } => (delete::ObjectKind::Cluster, name),
                DeleteCommand::Connection { name } => (delete::ObjectKind::Connection, name),
                DeleteCommand::NetworkPolicy { name } => (delete::ObjectKind::NetworkPolicy, name),
                DeleteCommand::Role { name } => (delete::ObjectKind::Role, name),
                DeleteCommand::Secret { name } => (delete::ObjectKind::Secret, name),
                DeleteCommand::Source { name } => (delete::ObjectKind::Source, name),
                DeleteCommand::Table { name } => (delete::ObjectKind::Table, name),
            };
            delete::run(&settings, kind, &name, yes).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[mz_ore::test]
    fn grouped_help_lists_all_subcommands() {
        let cmd = Args::command();
        let mut errors = Vec::new();
        for sub in cmd.get_subcommands() {
            let name = sub.get_name();
            // "help" is intentionally omitted from the grouped listing since
            // the footer line ("See 'mz-deploy help <command>'") already
            // tells users about it.
            if name == "help" || name == "completions" {
                continue;
            }

            // Find the line in GROUPED_HELP that starts with this command name.
            let line = GROUPED_HELP
                .lines()
                .find(|l| l.trim_start().starts_with(&format!("{name} ")));

            match line {
                None => errors.push(format!("missing command: {name}")),
                Some(line) => {
                    let about = sub
                        .get_about()
                        .expect("every subcommand should have an about")
                        .to_string();

                    if !line.contains(&about) {
                        errors.push(format!(
                            "description mismatch for '{name}':\n  \
                             GROUPED_HELP:{line}\n  \
                             clap about:   {about}"
                        ));
                    }
                }
            }
        }
        assert!(
            errors.is_empty(),
            "GROUPED_HELP is out of sync with Command variants:\n{}",
            errors.join("\n"),
        );
    }
}
