//! Who owns a run or a thread (RFC 0006, "Ownership").

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::runner::RequestContext;

/// Who created a run or a thread: the user and tenant of the request that created it.
/// Servers show a run or thread only to its owner.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct Owner {
    /// The caller's user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    /// The caller's tenant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
}

impl Owner {
    /// The owner of what `context` creates; `None` when it has no user and no tenant.
    ///
    /// ```
    /// use krusta_core::owner::Owner;
    /// use krusta_core::runner::RequestContext;
    ///
    /// let owner = Owner::of(&RequestContext::for_user("ana"));
    /// assert_eq!(owner.and_then(|o| o.user_id).as_deref(), Some("ana"));
    /// // A caller without user and tenant (authentication off) owns nothing.
    /// assert_eq!(Owner::of(&RequestContext::default()), None);
    /// ```
    pub fn of(context: &RequestContext) -> Option<Self> {
        (context.user_id.is_some() || context.tenant_id.is_some()).then(|| Self {
            user_id: context.user_id.clone(),
            tenant_id: context.tenant_id.clone(),
        })
    }

    /// Whether `context` owns something whose owner is `owner`: the same user and tenant.
    /// A context without user and tenant owns exactly what has no owner.
    ///
    /// ```
    /// use krusta_core::owner::Owner;
    /// use krusta_core::runner::RequestContext;
    ///
    /// let ana = RequestContext::for_user("ana");
    /// let owner = Owner::of(&ana);
    /// assert!(Owner::owns(owner.as_ref(), &ana));
    /// assert!(!Owner::owns(owner.as_ref(), &RequestContext::for_user("bob")));
    /// assert!(Owner::owns(None, &RequestContext::default()));
    /// ```
    pub fn owns(owner: Option<&Self>, context: &RequestContext) -> bool {
        owner == Self::of(context).as_ref()
    }
}
