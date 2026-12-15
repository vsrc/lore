// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Garbage collection of a server's local stores: frees the stored content that no branch of any
//! repository reaches.
//!
//! What is kept, and everything it reaches:
//!
//! - the latest revision of every branch, live or archived, of every repository;
//! - the metadata of every repository, scope and branch, and the branch points of each branch;
//! - the content published under a key, in any partition;
//! - content written or read within the safety window, which an upload in progress may reference.
//!
//! A revision that is kept for any of these reasons keeps its whole history, as a server takes a
//! revision it holds to be complete.
//!
//! A repository is one that a name maps to or that has metadata. The content of any other
//! partition is kept only by its published keys and the safety window.
//!
//! [`collect`] changes nothing on disk until it has checked what is left. It stops, with the
//! stores as they were, when content it has to keep can't be read or isn't there.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use anyhow::Context as _;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use lore_revision::branch;
use lore_revision::lore::RepositoryId;
use lore_revision::metadata::Metadata;
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::Collection;
use lore_revision::state::State;
use lore_revision::state::collect_fragments;
use lore_revision::state::no_link_traversal;
use lore_revision::state::reachable::AbsentPin;
use lore_revision::state::reachable::Content;
use lore_revision::state::reachable::ReachabilityWalk;
use lore_revision::util::request_tracker::StoreRequestTracker;
use lore_storage::Hash;
use lore_storage::ImmutableStore;
use lore_storage::KeyType;
use lore_storage::MutableStore;
use lore_storage::ReadConsistency;
use lore_storage::local::immutable_store::ImmutableStoreEntry;
use lore_storage::local::immutable_store::ImmutableStoreSettings;
use lore_storage::local::immutable_store::LocalImmutableStore;
use lore_storage::local::immutable_store::gc::ContentIndex;
use lore_storage::local::immutable_store::gc::PartitionUsage;
use lore_storage::local::immutable_store::gc::Reclaimed;
use lore_storage::local::immutable_store::gc::is_tombstone;
use lore_storage::local::store_lock::Attempt;
use lore_storage::local::store_lock::Intent;
use lore_storage::local::store_lock::StoreLock;
use tokio_stream::StreamExt;

/// How many problems an error names before it only counts them.
const NAMED_PROBLEMS: usize = 20;

/// Arguments of `loreserver gc`.
#[derive(Clone, Debug, clap::Args)]
pub struct GcArgs {
    /// Report what a run would free, and change nothing.
    #[arg(long)]
    pub dry_run: bool,

    /// Keep unreferenced content written or read within this time, such as `90s`, `30m` or `2h`.
    ///
    /// It protects uploads in progress. A read can be recorded up to an hour late, so the window
    /// covers an hour less for content that was only read.
    #[arg(long, value_name = "TIME", default_value = "2h", value_parser = parse_window)]
    pub safety_window: Duration,
}

/// Parses a whole number followed by `s`, `m`, `h` or `d`.
#[lore_macro::test_pub]
fn parse_window(text: &str) -> Result<Duration, String> {
    let invalid = || format!("'{text}' isn't a time such as 90s, 30m or 2h");
    let unit = text.chars().last().ok_or_else(invalid)?;
    let seconds = match unit {
        's' => 1,
        'm' => 60,
        'h' => 60 * 60,
        'd' => 24 * 60 * 60,
        _ => return Err(invalid()),
    };
    text[..text.len() - unit.len_utf8()]
        .parse::<u64>()
        .ok()
        .and_then(|count| count.checked_mul(seconds))
        .map(Duration::from_secs)
        .ok_or_else(invalid)
}

/// What a run found in one repository.
#[derive(Clone, Debug, Default)]
pub struct RepositoryReport {
    /// The repository's name, where its metadata holds one.
    pub name: Option<String>,
    /// Branches with a latest revision, archived ones included.
    pub branches: usize,
    /// What the repository stores, and what of it the run frees.
    pub usage: PartitionUsage,
}

/// What a run of [`collect`] found and did.
#[derive(Clone, Debug, Default)]
pub struct GcReport {
    /// Every repository.
    pub repositories: BTreeMap<RepositoryId, RepositoryReport>,
    /// What each partition that belongs to no repository stores.
    pub unknown: BTreeMap<RepositoryId, PartitionUsage>,
    /// Revisions kept.
    pub revisions: usize,
    /// Hashes kept only by the safety window, counted in each partition.
    pub recent: usize,
    /// Published keys that name content the store doesn't hold, and links of kept revisions into
    /// repositories the server doesn't hold, which keep nothing.
    pub dangling: Vec<String>,
    /// Size of the packfiles before and after, unless this was a dry run.
    pub reclaimed: Option<Reclaimed>,
}

impl GcReport {
    /// The sum of every partition's usage.
    pub fn total(&self) -> PartitionUsage {
        let repositories = self.repositories.values().map(|found| &found.usage);
        repositories
            .chain(self.unknown.values())
            .fold(PartitionUsage::default(), |sum, usage| PartitionUsage {
                entries: sum.entries + usage.entries,
                bytes: sum.bytes + usage.bytes,
                removed_entries: sum.removed_entries + usage.removed_entries,
                removed_bytes: sum.removed_bytes + usage.removed_bytes,
            })
    }
}

impl fmt::Display for GcReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let verb = if self.reclaimed.is_some() {
            "freed"
        } else {
            "can be freed"
        };
        let usage_line = |usage: &PartitionUsage| {
            format!(
                "{} of {} {verb} ({} of {} entries)",
                Size(usage.removed_bytes),
                Size(usage.bytes),
                usage.removed_entries,
                usage.entries
            )
        };
        for (id, found) in &self.repositories {
            writeln!(
                f,
                "Repository {} ({id}), {}: {}",
                found.name.as_deref().unwrap_or("without a name"),
                counted(found.branches, "branch", "branches"),
                usage_line(&found.usage)
            )?;
        }
        for (id, usage) in &self.unknown {
            writeln!(f, "No known repository ({id}): {}", usage_line(usage))?;
        }
        for dangling in &self.dangling {
            writeln!(f, "Note: {dangling}")?;
        }
        writeln!(
            f,
            "Kept {}, and {} for the safety window alone",
            counted(self.revisions, "revision", "revisions"),
            counted(self.recent, "unreferenced item", "unreferenced items")
        )?;
        writeln!(f, "Total: {}", usage_line(&self.total()))?;
        match &self.reclaimed {
            Some(reclaimed) => {
                write!(
                    f,
                    "Stored data went from {} to {}",
                    Size(reclaimed.size_before),
                    Size(reclaimed.size_after)
                )?;
                if reclaimed.kept_packfiles > 0 {
                    write!(
                        f,
                        "; {} couldn't be compacted and stayed as before",
                        counted(reclaimed.kept_packfiles, "file", "files")
                    )?;
                }
                Ok(())
            }
            None => write!(f, "Dry run, nothing was changed"),
        }
    }
}

fn counted(count: usize, one: &str, several: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { several })
}

/// A number of bytes, shown in the largest binary unit it fills.
struct Size(u64);

impl fmt::Display for Size {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
        if self.0 < 1024 {
            return write!(f, "{} B", self.0);
        }
        let mut size = self.0 as f64 / 1024.0;
        let mut unit = 0;
        while size >= 1024.0 && unit + 1 < UNITS.len() {
            size /= 1024.0;
            unit += 1;
        }
        write!(f, "{size:.1} {}", UNITS[unit])
    }
}

/// Collects the local stores at `immutable_path` and `mutable_path`, which no process may have in
/// use, and which have to exist.
///
/// # Errors
///
/// As [`collect`], and if the stores aren't there, are in use, or can't be opened.
pub async fn collect_at(
    immutable_path: &Path,
    mutable_path: &Path,
    mutable_settings: lore_storage::MutableStoreSettings,
    args: &GcArgs,
) -> Result<GcReport> {
    let immutable_directory = immutable_path.join("immutable");
    for directory in [&immutable_directory, &mutable_path.join("mutable")] {
        ensure!(
            directory.is_dir(),
            "There is no store at {}. Check the configuration",
            directory.display()
        );
    }

    // Held to the end, so that no server can start on the stores between two steps. The mutable
    // store's lock is nested in the immutable store's, so this one keeps both.
    let lock = StoreLock::without_state(&immutable_directory).context("opening the store lock")?;
    let Attempt::Acquired(_held) = lock
        .try_acquire_unjoined(Intent::Read)
        .await
        .context("taking the store lock")?
    else {
        bail!(
            "The store at {} is in use. Stop the server first",
            immutable_directory.display()
        );
    };

    let store = LocalImmutableStore::new(
        Some(immutable_path.to_path_buf()),
        ImmutableStoreSettings {
            protect_local_fragment: false,
            implicit_durable_stored: true,
            isolate_partitions: true,
            // A run must not count as a use of what it looks at.
            atime: false,
            initial_fan_out_level: lore_storage::local::fan_out::FAN_OUT_LEVEL_MAX,
            reuse_state_across_holds: true,
            ..Default::default()
        },
    )
    .await
    .context("opening the immutable store")?;
    let mutable = lore_storage::local::mutable_store::create(
        Some(mutable_path),
        mutable_settings,
        Arc::clone(&store) as Arc<dyn ImmutableStore>,
    )
    .await
    .context("opening the mutable store")?;

    collect(store, mutable, args).await
}

/// Frees the content of `immutable` that nothing kept reaches, see the [module](self), or with
/// `dry_run` reports what that would free. The stores must have no other user.
///
/// # Errors
///
/// If the stores can't be read or written, if kept content is missing or unreadable, or if
/// `immutable` holds content while `mutable` knows no repository, as with a wrong path to one of
/// them. Nothing on disk has changed then, except where writing the index or compacting the
/// packfiles failed, which loses no kept content and which the next run completes.
pub async fn collect(
    immutable: Arc<LocalImmutableStore>,
    mutable: Arc<dyn MutableStore>,
    args: &GcArgs,
) -> Result<GcReport> {
    let started = SystemTime::now();
    let index = immutable
        .content_index()
        .await
        .context("reading the store's index")?;
    let partitions: BTreeSet<RepositoryId> =
        index.keys().map(|(partition, _)| *partition).collect();
    let repositories = repositories(&mutable, &partitions).await?;
    ensure!(
        !repositories.is_empty() || index.is_empty(),
        "The store holds content but no repository. Check the paths in the configuration"
    );

    let mut report = GcReport::default();
    let mut walk = walk_over(&immutable, &mutable, &index);
    let mut tips = vec![];
    for &id in &repositories {
        let context = server_context(&immutable, &mutable, id);
        let found = add_repository(&mut walk, &mutable, &context, &mut report.dangling)
            .await
            .with_context(|| format!("reading the branches of repository {id}"))?;
        report.repositories.insert(
            id,
            RepositoryReport {
                name: found.name,
                branches: found.tips.len(),
                ..Default::default()
            },
        );
        tips.extend(found.tips.into_iter().map(|tip| (id, tip)));
    }
    for &id in partitions.union(&repositories) {
        add_published(&mut walk, &mutable, id, &mut report.dangling).await?;
    }
    walk.run()
        .await
        .context("Content that has to be kept can't be read. Nothing was changed")?;
    check_complete(&walk, &repositories, &mut report.dangling)?;
    check_tips(&immutable, &mutable, &index, walk.reached(), &tips).await?;
    report.revisions = walk.revision_count();

    let cutoff = started
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .saturating_sub(args.safety_window)
        .as_secs();
    report.recent = add_recent(&mut walk, &index, cutoff).await?;

    let keep = |entry: &ImmutableStoreEntry| {
        let content = (entry.partition, entry.address.hash);
        // A listing of the zero partition answers the keys of every partition, so what its own
        // keys name can't be told.
        entry.partition.is_zero() || is_tombstone(entry) || walk.reached().contains(&content)
    };
    let usage = immutable
        .usage(keep)
        .await
        .context("measuring what can be freed")?;
    for (id, usage) in usage {
        match report.repositories.get_mut(&id) {
            Some(found) => found.usage = usage,
            None => {
                report.unknown.insert(id, usage);
            }
        }
    }
    if args.dry_run {
        return Ok(report);
    }

    immutable
        .remove_entries(keep)
        .await
        .context("removing unreferenced entries")?;
    if let Err(err) = check_kept(&immutable, &index, walk.reached()).await {
        immutable
            .discard_changes()
            .await
            .context("dropping the changes after a failed check")?;
        return Err(err.context("The check before writing failed. Nothing was changed"));
    }
    report.reclaimed = Some(
        Arc::clone(&immutable)
            .reclaim()
            .await
            .context("compacting the store. No kept content is lost, run it again")?,
    );
    Ok(report)
}

fn walk_over<'a>(
    immutable: &Arc<LocalImmutableStore>,
    mutable: &Arc<dyn MutableStore>,
    index: &'a ContentIndex,
) -> ReachabilityWalk<'a> {
    ReachabilityWalk::new(
        Arc::clone(immutable) as Arc<dyn ImmutableStore>,
        Arc::clone(mutable),
        index,
    )
}

/// The keys of `partition` of type `key_type`, with their values.
async fn entries(
    mutable: &Arc<dyn MutableStore>,
    partition: RepositoryId,
    key_type: KeyType,
) -> Result<Vec<(Hash, Hash)>> {
    let listed = Arc::clone(mutable)
        .list(partition, key_type, ReadConsistency::Strong)
        .await
        .with_context(|| format!("listing the {key_type:?} keys of {partition}"))?;
    let entries: Vec<(Hash, Hash)> = listed.collect().await;
    Ok(entries
        .into_iter()
        .filter(|(_, value)| !value.is_zero())
        .collect())
}

/// The values of `partition`'s keys of type `key_type`.
async fn values(
    mutable: &Arc<dyn MutableStore>,
    partition: RepositoryId,
    key_type: KeyType,
) -> Result<Vec<Hash>> {
    let entries = entries(mutable, partition, key_type).await?;
    Ok(entries.into_iter().map(|(_, value)| value).collect())
}

/// Every repository a name maps to, and every one of `partitions` that has repository metadata, as
/// a repository whose rename or delete stopped part way has.
async fn repositories(
    mutable: &Arc<dyn MutableStore>,
    partitions: &BTreeSet<RepositoryId>,
) -> Result<BTreeSet<RepositoryId>> {
    let mut repositories: BTreeSet<RepositoryId> =
        values(mutable, RepositoryId::default(), KeyType::RepositoryId)
            .await?
            .into_iter()
            .map(|id| id.to_context().into())
            .collect();
    for &partition in partitions {
        if !partition.is_zero()
            && !values(mutable, partition, KeyType::RepositoryMetadata)
                .await?
                .is_empty()
        {
            repositories.insert(partition);
        }
    }
    Ok(repositories)
}

/// What [`add_repository`] found.
struct FoundRepository {
    name: Option<String>,
    /// The latest revision of each branch.
    tips: Vec<Hash>,
}

/// Adds what the keys of the repository `id` keep to `walk`.
async fn add_repository(
    walk: &mut ReachabilityWalk<'_>,
    mutable: &Arc<dyn MutableStore>,
    context: &Arc<RepositoryContext>,
    dangling: &mut Vec<String>,
) -> Result<FoundRepository> {
    let id = context.id;
    let mut name = None;
    let mut unstarted = HashSet::new();
    for hash in values(mutable, id, KeyType::RepositoryMetadata).await? {
        let metadata: Metadata = walk.add_metadata(id, hash).await?;
        name = metadata
            .get_string(repository::NAME)
            .ok()
            .map(str::to_owned)
            .or(name);
    }
    for hash in values(mutable, id, KeyType::ScopeMetadata).await? {
        walk.add_metadata(id, hash).await?;
    }
    for hash in values(mutable, id, KeyType::BranchMetadata).await? {
        let metadata = walk.add_metadata(id, hash).await?;
        if let Some(key) = unstarted_branch(walk, context, &metadata).await {
            unstarted.insert(key);
        }
        for point in branch::stack(&metadata) {
            if point.revision.is_zero() {
                continue;
            }
            if walk.holds(id, point.revision) {
                walk.add_revision(id, point.revision);
            } else {
                dangling.push(format!(
                    "a branch of repository {id} was created at revision {}, which the store doesn't hold",
                    point.revision
                ));
            }
        }
    }
    let tips: Vec<Hash> = entries(mutable, id, KeyType::BranchLatestPointer)
        .await?
        .into_iter()
        .filter(|(key, _)| !unstarted.contains(key))
        .map(|(_, tip)| tip)
        .collect();
    for &tip in &tips {
        walk.add_revision(id, tip);
    }
    Ok(FoundRepository { name, tips })
}

/// The key of the latest revision of the branch `metadata` describes, if that is still the revision
/// the branch was created at, and the store doesn't hold it. A client creates a branch before it
/// uploads the revision the branch starts at, so a first push that failed leaves such a branch. It
/// holds nothing, and a later push completes it. [`add_repository`] notes its branch point.
async fn unstarted_branch(
    walk: &ReachabilityWalk<'_>,
    context: &Arc<RepositoryContext>,
    metadata: &Metadata,
) -> Option<Hash> {
    let id = branch::id(metadata).ok()?;
    let point = branch::stack(metadata).first()?.revision;
    if point.is_zero() || walk.holds(context.id, point) {
        return None;
    }
    let latest = branch::load_latest_local(Arc::clone(context), id)
        .await
        .ok()?;
    if latest != point {
        return None;
    }
    let (key, key_type) = branch::mutable_key(context.salt(), branch::LATEST, context.id, id);
    Some(context.read_mutable_store().stored_typed_key(key, key_type))
}

/// Adds the content published under the keys of `partition` to `walk`.
async fn add_published(
    walk: &mut ReachabilityWalk<'_>,
    mutable: &Arc<dyn MutableStore>,
    partition: RepositoryId,
    dangling: &mut Vec<String>,
) -> Result<()> {
    if partition.is_zero() {
        return Ok(());
    }
    for hash in values(mutable, partition, KeyType::Resolve).await? {
        if walk.holds(partition, hash) {
            walk.add_content(partition, hash);
        } else {
            dangling.push(format!(
                "a published key of {partition} names {hash}, which the store doesn't hold"
            ));
        }
    }
    Ok(())
}

/// Fails if `walk` didn't find content that is referenced. A link into a repository that isn't one
/// of `repositories` can't be followed, and is added to `dangling`.
fn check_complete(
    walk: &ReachabilityWalk<'_>,
    repositories: &BTreeSet<RepositoryId>,
    dangling: &mut Vec<String>,
) -> Result<()> {
    let describe_pin = |pin: &AbsentPin| {
        format!(
            "a link in repository {} is pinned to revision {} of repository {}, which the store doesn't hold",
            pin.repository, pin.revision, pin.linked
        )
    };
    let (broken, foreign): (Vec<&AbsentPin>, Vec<&AbsentPin>) = walk
        .absent_pins()
        .iter()
        .partition(|pin| repositories.contains(&pin.linked));
    dangling.extend(foreign.into_iter().map(describe_pin));

    let problems: Vec<String> = walk
        .missing()
        .iter()
        .map(|(repository, hash)| format!("{hash} of repository {repository} is missing"))
        .chain(broken.into_iter().map(describe_pin))
        .collect();
    fail_naming(
        "Content that has to be kept isn't in the store, as after a crash, a damaged file or with a \
         `max_size` that evicted it. Nothing was changed",
        &problems,
    )
}

/// Fails with `message` and the first of `problems`, unless there are none.
fn fail_naming(message: &str, problems: &[String]) -> Result<()> {
    if problems.is_empty() {
        return Ok(());
    }
    let named = &problems[..problems.len().min(NAMED_PROBLEMS)];
    bail!(
        "{message}. {} problems, the first of them:\n  {}",
        problems.len(),
        named.join("\n  ")
    );
}

/// Adds to `walk` the content that was written or read after `cutoff`, with the fragments of what is
/// stored as a list and all that a revision reaches, whenever those were written: the server would
/// take the rest to be there. A revision that isn't complete is left out, so that a client uploads
/// it again after the rest. Answers how much that adds to what the walk reached.
async fn add_recent(
    walk: &mut ReachabilityWalk<'_>,
    index: &ContentIndex,
    cutoff: u64,
) -> Result<usize> {
    let reached = walk.reached().len();
    let recent = index
        .iter()
        .filter(|(content, held)| held.last_access > cutoff && held.payload && !content.0.is_zero())
        .map(|(&content, _)| content);
    walk.run_held(recent)
        .await
        .context("Recently uploaded content can't be read. Nothing was changed")?;
    Ok(walk
        .reached()
        .iter()
        .filter(|content| index.contains_key(content))
        .count()
        .saturating_sub(reached))
}

/// Checks that `reached` holds what each of `tips` references, as a push of it would collect it,
/// which doesn't rely on the walk that found `reached`.
async fn check_tips(
    immutable: &Arc<LocalImmutableStore>,
    mutable: &Arc<dyn MutableStore>,
    index: &ContentIndex,
    reached: &HashSet<Content>,
    tips: &[(RepositoryId, Hash)],
) -> Result<()> {
    let mut problems = vec![];
    for &(id, tip) in tips {
        let repository = server_context(immutable, mutable, id);
        let state = State::deserialize(Arc::clone(&repository), tip)
            .await
            .with_context(|| format!("reading the latest revision {tip} of a branch"))?;
        let addresses = collect_fragments(
            repository,
            State::new(),
            state,
            Collection::All,
            Arc::new(StoreRequestTracker::default()),
        )
        .await
        .with_context(|| format!("collecting the content of revision {tip}"))?;
        for address in addresses {
            let content = (id, address.hash);
            if !reached.contains(&content) || !index.contains_key(&content) {
                problems.push(format!("{} of repository {id}", address.hash));
            }
        }
    }
    fail_naming(
        "The check of every branch found content to keep that the collection missed. Nothing was changed",
        &problems,
    )
}

/// Checks that after the removal the store holds everything in `reached` that `before` held.
async fn check_kept(
    immutable: &Arc<LocalImmutableStore>,
    before: &ContentIndex,
    reached: &HashSet<Content>,
) -> Result<()> {
    let after = immutable.content_index().await?;
    let problems: Vec<String> = reached
        .iter()
        .filter(|content| {
            let payload =
                |index: &ContentIndex| index.get(content).is_some_and(|held| held.payload);
            payload(before) && !payload(&after)
        })
        .map(|(repository, hash)| format!("{hash} of repository {repository}"))
        .collect();
    fail_naming("Content that has to be kept would be removed", &problems)
}

fn server_context(
    immutable: &Arc<LocalImmutableStore>,
    mutable: &Arc<dyn MutableStore>,
    id: RepositoryId,
) -> Arc<RepositoryContext> {
    Arc::new(RepositoryContext::new_server_context(
        Arc::clone(immutable) as Arc<dyn ImmutableStore>,
        Arc::clone(mutable),
        id,
        no_link_traversal(),
    ))
}
