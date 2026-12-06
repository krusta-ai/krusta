//! Where something lives: a tenant and, optionally, a project (RFC 0011).

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::id::{ProjectId, TenantId};

/// Where something lives. Every storage call receives the tenant; listings may also narrow
/// to a project.
///
/// The default, [`Scope::local`], is the `default` tenant with no project: what every API
/// uses when nothing is said, so an app without tenants never builds one.
///
/// ```
/// use krusta_core::id::{ProjectId, TenantId};
/// use krusta_core::scope::Scope;
///
/// assert_eq!(Scope::default(), Scope::local());
/// assert_eq!(Scope::local().tenant_id, TenantId::local());
///
/// let scope = Scope::tenant(TenantId::try_from("acme")?)
///     .with_project(ProjectId::try_from("billing")?);
/// assert_eq!(scope.project_id.map(String::from).as_deref(), Some("billing"));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct Scope {
    /// The tenant: the isolation boundary.
    pub tenant_id: TenantId,
    /// The project inside the tenant; `None` is the tenant root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,
}

impl Scope {
    /// The `default` tenant, with no project.
    pub fn local() -> Self {
        Self::tenant(TenantId::local())
    }

    /// The root of `tenant_id`, with no project.
    pub fn tenant(tenant_id: TenantId) -> Self {
        Self {
            tenant_id,
            project_id: None,
        }
    }

    /// The same tenant, narrowed to `project_id`.
    #[must_use]
    pub fn with_project(self, project_id: ProjectId) -> Self {
        Self {
            project_id: Some(project_id),
            ..self
        }
    }
}

impl Default for Scope {
    fn default() -> Self {
        Self::local()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tenant_root_has_no_project_on_the_wire() {
        let json = serde_json::to_value(Scope::local()).unwrap();
        assert_eq!(json, serde_json::json!({ "tenant_id": "default" }));
        let back: Scope = serde_json::from_value(json).unwrap();
        assert_eq!(back, Scope::local());
    }
}
