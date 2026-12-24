//! Who may push and who may query. The open-source server has one static token for every
//! push source; other schemes implement [`Auth`].

/// Decides whether a bearer token may push to a source.
pub trait Auth: Send + Sync + 'static {
    fn push_allowed(&self, token: &str, source: &str) -> bool;
    /// Decides whether a bearer token may run queries.
    fn query_allowed(&self, token: &str) -> bool;
    /// Decides whether a bearer token may read the status page and metrics.
    fn admin_allowed(&self, token: &str) -> bool;
}

/// One push token for every push source (`server.push_token`) and one query
/// token (`server.query_token`). Without a token every request of that kind
/// is refused.
pub struct StaticTokens {
    push: Option<String>,
    query: Option<String>,
    admin: Option<String>,
}

impl StaticTokens {
    pub fn new(push: Option<String>, query: Option<String>, admin: Option<String>) -> Self {
        Self { push, query, admin }
    }
}

/// Leaves the token out: it is a credential.
impl std::fmt::Debug for StaticTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticTokens")
            .field("push", &self.push.as_ref().map(|_| "<set>"))
            .field("query", &self.query.as_ref().map(|_| "<set>"))
            .field("admin", &self.admin.as_ref().map(|_| "<set>"))
            .finish()
    }
}

impl Auth for StaticTokens {
    fn push_allowed(&self, token: &str, _source: &str) -> bool {
        self.push
            .as_deref()
            .is_some_and(|p| same(p.as_bytes(), token.as_bytes()))
    }

    fn query_allowed(&self, token: &str) -> bool {
        self.query
            .as_deref()
            .is_some_and(|q| same(q.as_bytes(), token.as_bytes()))
    }

    fn admin_allowed(&self, token: &str) -> bool {
        self.admin
            .as_deref()
            .is_some_and(|a| same(a.as_bytes(), token.as_bytes()))
    }
}

/// Byte equality in time that depends only on the lengths, so a wrong
/// token does not tell how much of it matched.
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::{Auth, StaticTokens, same};

    #[test]
    fn query_allowed_only_accepts_the_query_token() {
        let t = StaticTokens::new(
            Some("push-token-0123456789".to_owned()),
            Some("query-token-0123456789".to_owned()),
            None,
        );
        assert!(t.query_allowed("query-token-0123456789"));
        assert!(!t.query_allowed("push-token-0123456789"));
        assert!(!t.query_allowed(""));
        assert!(t.push_allowed("push-token-0123456789", "s"));
        assert!(!t.push_allowed("query-token-0123456789", "s"));
    }

    #[test]
    fn without_a_query_token_nothing_may_query() {
        let t = StaticTokens::new(Some("push-token-0123456789".to_owned()), None, None);
        assert!(!t.query_allowed("push-token-0123456789"));
        assert!(!t.query_allowed(""));
        let none = StaticTokens::new(None, None, None);
        assert!(!none.query_allowed(""));
    }

    #[test]
    fn same_compares_every_byte() {
        assert!(same(b"", b""));
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd"));
        assert!(!same(b"abc", b"xbc"));
        assert!(!same(b"abc", b"ab"));
        assert!(!same(b"ab", b"abc"));
    }
}
