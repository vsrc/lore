// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use clap::Parser;
use lore::interface::LoreBranchDeleteEventData;
use lore::interface::LoreBranchDeleteHeldEventData;
use lore::interface::LoreEvent;
use lore::interface::LoreString;
use lore_client::cli::LoreCli;
use lore_client::commands::branch::ContentGone;
use lore_client::commands::branch::DeleteDecision;
use lore_client::commands::branch::DeleteFindings;
use lore_client::commands::branch::content_gone_report;
use lore_client::commands::branch::delete_confirmed;
use lore_client::commands::branch::delete_decision;
use lore_client::commands::branch::delete_report;
use lore_client::commands::branch::queued_delete_report;

/// `lore branch delete` takes a branch name and `--force`, and nothing without a name.
#[test]
fn branch_delete_parses_a_name_and_force() {
    assert!(LoreCli::try_parse_from(["lore", "branch", "delete", "feature"]).is_ok());
    assert!(LoreCli::try_parse_from(["lore", "branch", "delete", "feature", "--force"]).is_ok());
    assert!(LoreCli::try_parse_from(["lore", "branch", "delete"]).is_err());
    assert!(LoreCli::try_parse_from(["lore", "branch", "delete", "feature", "--nope"]).is_err());
}

/// The report says nothing of what is zero, and says the rest in the words the command promises.
#[test]
fn the_report_names_unmerged_and_unpushed_revisions() {
    let none = DeleteFindings::default();
    assert!(delete_report("feature", &none).is_empty());

    let findings = DeleteFindings {
        unmerged_revisions: 3,
        freed_bytes: 2048,
        unpushed_revisions: 2,
        ..Default::default()
    };
    assert_eq!(
        delete_report("feature", &findings),
        [
            "Branch feature has 3 revisions that no other branch holds (about 2.00 KiB on the server).",
            "2 local revisions were never pushed; they stay on this machine only.",
        ]
    );

    let single = DeleteFindings {
        unmerged_revisions: 1,
        freed_bytes: 873,
        unpushed_revisions: 1,
        ..Default::default()
    };
    assert_eq!(
        delete_report("feature", &single),
        [
            "Branch feature has 1 revision that no other branch holds (about 873 bytes on the server).",
            "1 local revision was never pushed; it stays on this machine only.",
        ]
    );
}

/// A branch with nothing unmerged is deleted without asking, an unmerged one is deleted with
/// `--force`, and otherwise the user is asked, or the delete refused where nobody can be.
#[test]
fn the_decision_follows_unmerged_revisions_force_and_interactivity() {
    for interactive in [true, false] {
        assert_eq!(
            delete_decision(0, false, interactive),
            DeleteDecision::Delete
        );
        assert_eq!(
            delete_decision(7, true, interactive),
            DeleteDecision::Delete
        );
    }
    assert_eq!(delete_decision(7, false, true), DeleteDecision::Ask);
    assert_eq!(delete_decision(7, false, false), DeleteDecision::Refuse);
}

/// Only `y` and `yes`, in any case, confirm the delete.
#[test]
fn only_yes_confirms() {
    for yes in ["y\n", "Y", " yes ", "YES\r\n"] {
        assert!(delete_confirmed(yes), "{yes:?}");
    }
    for no in ["", "\n", "n", "no", "yep", "ye"] {
        assert!(!delete_confirmed(no), "{no:?}");
    }
}

/// Without the server the report says so first, and names no size, which only the server knows.
#[test]
fn the_delete_report_without_the_server_is_what_this_machine_knows() {
    let findings = DeleteFindings {
        unmerged_revisions: 2,
        local: true,
        ..Default::default()
    };
    assert_eq!(
        delete_report("feature", &findings),
        [
            "The server can't be reached, so this is what this machine knows of the branch.",
            "Branch feature has 2 revisions that no other local branch holds.",
        ]
    );
}

/// A push or a sync tells a queued delete that went through, one that waits and one that was
/// dropped apart, and prints nothing for another event.
#[test]
fn a_queued_delete_is_reported_by_what_became_of_it() {
    let held = |rejected| {
        LoreEvent::BranchDeleteHeld(LoreBranchDeleteHeldEventData {
            name: LoreString::from("feature"),
            reason: LoreString::from("a reason"),
            rejected,
        })
    };
    let deleted = LoreEvent::BranchDelete(LoreBranchDeleteEventData {
        name: LoreString::from("feature"),
        queued: 0,
    });
    assert_eq!(
        queued_delete_report(&deleted).as_deref(),
        Some("Deleted branch feature on the server, as queued.")
    );
    assert_eq!(
        queued_delete_report(&held(0)).as_deref(),
        Some("The delete of branch feature still waits: a reason.")
    );
    assert!(
        queued_delete_report(&held(1))
            .is_some_and(|line| line.contains("not deleted") && line.contains("a reason")),
    );
    assert_eq!(
        queued_delete_report(&LoreEvent::End(Default::default())),
        None
    );
}

/// The report of content that is gone names the file where there is one, and offers the squash
/// merge only where a local merge needs the content.
#[test]
fn the_content_gone_report_offers_a_squash_only_for_a_merge() {
    let file = ContentGone {
        path: "dir/file.bin".to_string(),
        ..Default::default()
    };
    let lines = content_gone_report(&file);
    assert!(lines[0].contains("dir/file.bin"), "{lines:?}");
    assert!(!lines.iter().any(|line| line.contains("to-squash")));

    let merge = lore::interface::Hash::from([7; 32]);
    let lines = content_gone_report(&ContentGone {
        merge,
        ..Default::default()
    });
    assert!(lines[0].starts_with("Revision "), "{lines:?}");
    assert!(
        lines
            .iter()
            .any(|line| line.ends_with(&format!("lore branch merge to-squash {merge}")))
    );
}

/// `lore branch merge to-squash` takes one revision or none.
#[test]
fn merge_to_squash_parses_an_optional_revision() {
    let parses = |arguments: &[&str]| {
        LoreCli::try_parse_from(
            ["lore", "branch", "merge", "to-squash"]
                .iter()
                .chain(arguments),
        )
        .is_ok()
    };
    assert!(parses(&[]));
    assert!(parses(&["abc123"]));
    assert!(!parses(&["abc123", "def456"]));
}
