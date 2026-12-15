// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use clap::Parser;
use lore_client::cli::LoreCli;
use lore_client::commands::branch::DeleteDecision;
use lore_client::commands::branch::DeleteFindings;
use lore_client::commands::branch::delete_confirmed;
use lore_client::commands::branch::delete_decision;
use lore_client::commands::branch::delete_report;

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
