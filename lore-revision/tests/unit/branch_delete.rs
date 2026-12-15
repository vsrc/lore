// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::collections::HashMap;

use lore_base::types::Hash;
use lore_revision::branch::delete::count_unpushed;

fn hash(seed: u8) -> Hash {
    Hash::from([seed; 32])
}

/// A first-parent chain `4 -> 3 -> 2 -> 1 -> zero`, as a parent lookup.
fn chain() -> HashMap<Hash, Hash> {
    HashMap::from([
        (hash(4), hash(3)),
        (hash(3), hash(2)),
        (hash(2), hash(1)),
        (hash(1), Hash::default()),
    ])
}

/// The count is the revisions from the local latest down to, and not including, the remote's.
#[tokio::test]
async fn the_count_stops_at_the_remote_latest() {
    let parents = chain();

    let count = count_unpushed(hash(4), hash(2), 100, |revision| {
        let parent = parents.get(&revision).copied();
        async move { parent }
    })
    .await;

    assert_eq!(count, 2);
}

/// A local latest the remote holds, and a branch with no local latest, have none unpushed.
#[tokio::test]
async fn nothing_is_unpushed_where_the_remote_has_the_latest_or_the_branch_is_not_local() {
    let parents = chain();
    let parent = |revision| {
        let parent = parents.get(&revision).copied();
        async move { parent }
    };

    assert_eq!(count_unpushed(hash(4), hash(4), 100, parent).await, 0);
    assert_eq!(
        count_unpushed(Hash::default(), hash(4), 100, parent).await,
        0
    );
}

/// A branch the remote has no latest for counts its whole chain, and a chain longer than the limit
/// counts the limit.
#[tokio::test]
async fn the_count_covers_the_chain_up_to_the_limit() {
    let parents = chain();
    let parent = |revision| {
        let parent = parents.get(&revision).copied();
        async move { parent }
    };

    assert_eq!(
        count_unpushed(hash(4), Hash::default(), 100, parent).await,
        4
    );
    assert_eq!(count_unpushed(hash(4), Hash::default(), 3, parent).await, 3);
}

/// A revision that can't be read ends the walk with what it counted.
#[tokio::test]
async fn an_unreadable_revision_ends_the_count() {
    let count = count_unpushed(hash(4), Hash::default(), 100, |_| async { None }).await;

    assert_eq!(count, 1);
}
