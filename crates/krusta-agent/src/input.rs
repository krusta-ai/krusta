//! What a run starts from: [`AgentInput`].

use krusta_core::message::Message;

/// The new messages of a run, usually one user message.
///
/// Every `generate`/`stream` method takes `impl Into<AgentInput>`, so a `&str`, a
/// `String`, a [`Message`] or a `Vec<Message>` can be passed directly. Text becomes one
/// user message.
///
/// ```
/// use krusta_agent::AgentInput;
/// use krusta_core::message::{Message, Role};
///
/// let input = AgentInput::from("Olá!");
/// assert_eq!(input.messages()[0].role, Role::User);
///
/// let input = AgentInput::from(vec![Message::user("a"), Message::assistant("b")]);
/// assert_eq!(input.messages().len(), 2);
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AgentInput {
    messages: Vec<Message>,
}

impl AgentInput {
    /// Input made of `messages`, in order.
    pub fn new(messages: Vec<Message>) -> Self {
        Self { messages }
    }

    /// The messages, in order.
    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// Takes the messages out.
    pub fn into_messages(self) -> Vec<Message> {
        self.messages
    }
}

impl From<&str> for AgentInput {
    fn from(text: &str) -> Self {
        Self::new(vec![Message::user(text)])
    }
}

impl From<String> for AgentInput {
    fn from(text: String) -> Self {
        Self::new(vec![Message::user(text)])
    }
}

impl From<Message> for AgentInput {
    fn from(message: Message) -> Self {
        Self::new(vec![message])
    }
}

impl From<Vec<Message>> for AgentInput {
    fn from(messages: Vec<Message>) -> Self {
        Self::new(messages)
    }
}

/// Collects messages, in order, into an input.
///
/// ```
/// use krusta_agent::AgentInput;
/// use krusta_core::message::Message;
///
/// let input: AgentInput = ["a", "b"].into_iter().map(Message::user).collect();
/// assert_eq!(input.messages().len(), 2);
/// ```
impl FromIterator<Message> for AgentInput {
    fn from_iter<I: IntoIterator<Item = Message>>(iter: I) -> Self {
        Self::new(iter.into_iter().collect())
    }
}
