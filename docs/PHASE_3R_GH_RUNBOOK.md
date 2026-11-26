# Phase 3R GitHub Actions runbook

The workflow runs from a private repository's default branch. It compares ClickHouse, TimescaleDB and QuestDB sequentially on one standard Ubuntu 24.04 runner. Start with smoke. Each other workload requires its own manual dispatch. [GitHub manual workflow instructions](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow)

## Before the initial upload

The initial upload to `0xSpoody/Parity` was completed after GitHub confirmed private visibility and administrator access, and Git confirmed an empty remote. The procedure below records that review. For any future upload, verify the owner, repository name, privacy, current default branch and remote history. No billing or visibility changes are needed for this inspection.

The exact reviewed initial paths are in [INITIAL_UPLOAD_FILES.txt](INITIAL_UPLOAD_FILES.txt) and match commit `281090a677c3d0934ebf608b58bfac584e647586`. Subsequent experimental additions receive separate staged-path and content reviews. The scoped audit checks file types, fixture provenance, references, local credentials and restricted files. Its detailed excluded-path inventory and hashes stay under the ignored target directory. The allowed CSV and binary fixtures are small synthetic regression inputs and a schema header. Keep original exchange and provider downloads, test credentials, private keys, environment files, experimental databases, backups, generated datasets, native binaries and raw historical logs local.

Once access is verified and the audit is approved, run these commands from the Parity repository. The remote already uses the expected address. Use the optional remote-add command only if the repository has no origin. If remote history exists, inspect it and reconcile it in a separate branch before publishing a reviewed change. A failed read must not be treated as an empty remote.

```powershell
git status --short --branch
git remote -v
git ls-remote --symref origin HEAD refs/heads/main
if ($LASTEXITCODE) { throw 'Resolve access before staging or publishing' }

# Run only when origin is absent and the owner has confirmed this private URL.
# git remote add origin https://github.com/0xSpoody/Parity.git

python scripts/audit-initial-upload.py --manifest docs/INITIAL_UPLOAD_FILES.txt --quick
if ($LASTEXITCODE) { throw 'Audit or reviewed path check failed' }
$reviewed = @(Get-Content -LiteralPath docs/INITIAL_UPLOAD_FILES.txt -Encoding UTF8 | Sort-Object)
git --literal-pathspecs add --pathspec-from-file=docs/INITIAL_UPLOAD_FILES.txt
if ($LASTEXITCODE) { throw 'Staging failed' }
$staged = @(git -c core.quotepath=false diff --cached --name-only | Sort-Object)
if ($LASTEXITCODE -or (Compare-Object $reviewed $staged)) { throw 'Staged paths differ from review' }
git -c core.whitespace=cr-at-eol diff --cached --check -- . ':(exclude)experiments/distribution/sbe-generated/' ':(exclude)experiments/distribution/java/Interop.java'
if ($LASTEXITCODE) { throw 'Resolve staging errors before committing' }
git diff --cached --stat
git diff --cached -- .github bootstrap experiments scripts docs
git status --short
# After reviewing the staged content and confirming the remote has no prior history.
git commit -m "Initialize Parity and stage matched historical database evaluation"
if ($LASTEXITCODE) { throw 'Commit failed' }
git push -u origin main
if ($LASTEXITCODE) { throw 'Push failed' }
git rev-parse HEAD
git ls-remote origin refs/heads/main
```

Use an account and checkout already authorized for this repository. Git Credential Manager can use GitHub browser sign-in if an account with access is available. Never paste a credential into the remote URL, command history, a file or chat. Check that the printed local and remote commit IDs match. Publish only main. The local Codex snapshot reference is outside the reviewed branch.

The whitespace check excludes the unchanged generated SBE sources and the original Java comparison fixture. The isolated preview recorded their pre-existing trailing whitespace and final blank lines. These files still receive content, size and staged-path review.

## Dispatch and retrieve evidence

1. On GitHub open **Actions** → **Phase 3R matched Linux databases**. Confirm the workflow is on main and approved actions are permitted.
2. Choose **Run workflow**, then branch **main** and mode **smoke**. Leave both numerical overrides at zero for the defaults. Confirm available included runner minutes and the repository's spending controls before choosing **Run workflow**.
3. Open the run and record its URL, run ID, attempt number and commit. Verify the run's head SHA against the intended Git commit. GitHub can briefly dispatch against the previous main revision after a push. Cancel a stale dispatch, retain its run and logs, wait for the GitHub branch API to report the intended SHA and verify the replacement run. Check all three workloads, financial oracles and each candidate's cleanup.
4. Download the artifact named **parity-phase-3r-linux-RUN_ID-RUN_ATTEMPT** from the run summary. Keep the original archive and hash it locally before extracting. Artifacts expire after seven days. Save approved synthetic summaries separately and keep the raw archive out of Git.
5. Inspect **summary.md**, **summary.json**, **dataset.json** and each candidate directory. Compare stage/exit status before chart or ingestion metrics. Open the corresponding failure output when evidence is missing.

```powershell
Get-FileHash -Algorithm SHA256 -LiteralPath 'parity-phase-3r-linux-RUN_ID-RUN_ATTEMPT.zip'
# If GitHub CLI is already installed and authenticated:
gh run download RUN_ID --repo 0xSpoody/Parity --name parity-phase-3r-linux-RUN_ID-RUN_ATTEMPT --dir target/phase-3r-gh/downloaded/RUN_ID
```

| Mode | Default observations / candles | Allowed observation range | Candidate time cap | Estimated total runner use |
| --- | --- | --- | --- | --- |
| Smoke | 100,000 / 14,000 | 10,000–250,000 | 12 minutes each | 8–35 minutes |
| Standard | 1,000,000 / 155,000 | 10,000–2,000,000 | 30 minutes each | 20–95 minutes |
| Extended | 10,000,000 / 200,000 | 10,000–10,000,000 | 40 minutes each | 50–145 minutes when capacity permits |
| Recovery | 1,000,000 / 155,000 | 10,000–2,000,000 | 30 minutes each | Matched restoration, correction, retention and bounded chart probes |
| Query | 10,000 / 155,000 | 10,000–250,000 | 15 minutes each | Matched chart plans and timed reads, plus TimescaleDB scoped retention |

Durations are planning estimates. The job cap is 150 minutes. Start standard only after a complete smoke round. Extended requires sufficient included quota, free disk and a reviewed standard result. The default free-disk preflight thresholds are 9, 11 and 22 GiB, respectively. Extended overrides up to two million rows use the standard disk formula. The runner removes its disposable volumes and candidate images newly fetched on GitHub, and aborts a candidate at 4 GiB free. Hosted runners may have less usable disk. A preflight refusal is a capacity result. Use the restrained override on the same runner class when appropriate and label the actual dataset size. Each engine is capped at 1.5 CPUs and 3 GiB of memory, allowing room for the Rust client and Docker. The artifact collector caps each log at 2 MiB and excludes archives, volumes and full generated corpora. Typical synthetic evidence should be much smaller than the runner's database scratch footprint. [Private runner specifications and billing](https://docs.github.com/en/actions/reference/runners/github-hosted-runners#standard-runners-for-private-repositories)

## Failure recovery and interpretation

Record the exact failed stage and candidate. Gather the partial artifact, job log and configuration before changing the workflow. Diagnose resource and execution failure separately from a financial oracle mismatch. A corrected run on a new VM is a new round. Use all three candidates from the same round for a matched comparison. Reuse unchanged Windows evidence, which is reported separately.

Treat query visibility, write response, locally verified durability and post-restart reconstruction as separate measurements. The discarded-receipt test verifies application-level replay after a deliberate receipt loss. A packet-level ambiguous acknowledgement and power or host failure remain separate gates. For reads, distinguish SQL planning, engine execution, Rust response and decoding, and delayed scheduling. Warm samples use prior reads on the mounted history. The job does not clear the guest's filesystem cache. Record sample counts and exact returned rows before interpreting p99 or p99.9. These are virtualized hosted results. Dedicated production sizing and owner approval remain separate. [Phase 3R report](PHASE_3R.md)
