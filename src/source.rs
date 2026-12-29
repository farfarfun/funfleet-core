//! Bounds for importing a read-only source tree. The caller decides which
//! file types to accept and must refuse redirects on all object requests.
use std::collections::HashSet;

pub struct PinnedRepository {
    root: String,
    commit: String,
}

fn object_id(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn segment(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && !value.starts_with('.')
        && !value.ends_with('.')
        && value
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Safe to compare using Git's literal forward-slash path convention.
/// Reject traversal and hidden components before looking up a path.
pub fn relative_name(path: &str) -> bool {
    path.len() <= 512 && path.split('/').count() <= 8 && path.split('/').all(segment)
}

impl PinnedRepository {
    /// Accept only GitHub HTTPS owner/repository pairs and full commit IDs.
    /// All subsequent endpoints are synthesized, never taken from response URLs.
    pub fn github(raw: &str, commit: &str) -> Option<Self> {
        let (owner, repo) = raw.strip_prefix("https://github.com/")?.split_once('/')?;
        let repo = repo.strip_suffix(".git").unwrap_or(repo);
        if !object_id(commit)
            || ![owner, repo]
                .into_iter()
                .all(|part| part.is_ascii() && segment(part))
        {
            return None;
        }
        Some(Self {
            root: format!("https://api.github.com/repos/{owner}/{repo}/git"),
            commit: commit.to_ascii_lowercase(),
        })
    }

    pub fn commit_url(&self) -> String {
        format!("{}/commits/{}", self.root, self.commit)
    }

    pub fn tree_url(&self, sha: &str) -> Option<String> {
        object_id(sha).then(|| format!("{}/trees/{sha}", self.root))
    }

    pub fn blob_url(&self, sha: &str) -> Option<String> {
        object_id(sha).then(|| format!("{}/blobs/{sha}", self.root))
    }
}

/// Account for the decoded size, not its compressed or base64 representation.
pub struct TreeBudget {
    files: usize,
    bytes: usize,
    seen: HashSet<String>,
}
impl TreeBudget {
    pub fn new(files: usize, bytes: usize) -> Self {
        Self {
            files,
            bytes,
            seen: HashSet::new(),
        }
    }

    /// Reserve a regular, non-executable blob once. Reject links, executable
    /// scripts, submodules, ambiguous names and size overflows.
    pub fn reserve(&mut self, path: &str, mode: &str, bytes: usize) -> bool {
        if mode != "100644"
            || !relative_name(path)
            || self.files == 0
            || bytes > self.bytes
            || !self.seen.insert(path.to_lowercase())
        {
            return false;
        }
        self.files -= 1;
        self.bytes -= bytes;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_synthesizes_public_pinned_object_urls() {
        let sha = "a".repeat(40);
        let valid = "https://github.com/example/tree.git";
        let pin = PinnedRepository::github(valid, &sha).unwrap();
        assert_eq!(
            pin.commit_url(),
            format!("https://api.github.com/repos/example/tree/git/commits/{sha}")
        );
        assert!(pin.tree_url(&sha).is_some() && pin.blob_url(&sha).is_some());
        for repo in [
            "http://github.com/o/r",
            "https://github.com@127.0.0.1/o/r",
            "https://169.254.169.254/latest/meta-data",
            "https://github.com/o/../r",
            "https://github.com/o/r?q",
            "https://github.com/%2f/r",
        ] {
            assert!(PinnedRepository::github(repo, &sha).is_none());
        }
        for invalid in ["main", "abcdef", "../object", "/untrusted"] {
            assert!(PinnedRepository::github(valid, invalid).is_none());
            assert!(pin.tree_url(invalid).is_none() && pin.blob_url(invalid).is_none());
        }
    }

    #[test]
    fn rejects_links_aliases_and_unbounded_trees() {
        let mut budget = TreeBudget::new(2, 10);
        for path in [
            "/absolute",
            "a/../../b",
            "a//b",
            "a/.git/config",
            "b\\..\\c",
            "C:/a",
            "a%2fb",
        ] {
            assert!(!budget.reserve(path, "100644", 0));
        }
        for mode in ["120000", "100755", "160000", "040000"] {
            assert!(!budget.reserve("a", mode, 0));
        }
        assert!(budget.reserve("Guide.md", "100644", 4));
        assert!(!budget.reserve("guide.md", "100644", 1));
        assert!(!budget.reserve("other", "100644", usize::MAX));
        assert!(budget.reserve("references/架构.md", "100644", 6));
        assert!(!budget.reserve("third", "100644", 0));
    }
}
