use laravel::config::Section;

/// The agent's settings, read from `.env`.
#[derive(Debug, Clone, Section)]
pub struct Krusta {
    /// The model that answers, as `<provider>/<model>` (for example
    /// `anthropic/claude-sonnet-5-5`), or `echo` for the built-in model that repeats the
    /// user's message and needs no API key.
    #[env("KRUSTA_MODEL", default = "echo")]
    pub model: String,
}
