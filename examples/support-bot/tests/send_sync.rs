//! Compile-time checks: the example's shared handles are `Send + Sync` (AGENTS.md rule 35).
//! This file only has to compile.

use krusta_example_support_bot::{OpenTicket, Ticket, TicketDesk};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TicketDesk>();
    assert_send_sync::<OpenTicket>();
    assert_send_sync::<Ticket>();
};
