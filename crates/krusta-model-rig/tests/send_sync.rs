//! Compile-time checks: the provider handles are `Send + Sync` (AGENTS.md rules 12 and 35).
//! This file only has to compile.

use krusta_model_rig::cloudflare::{AiGateway, AiGatewayBuilder, WorkersAi, WorkersAiBuilder};
use krusta_model_rig::foundry::Foundry;
use krusta_model_rig::{RigEmbedding, RigModel};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    const fn assert_send<T: Send>() {}
    assert_send_sync::<Foundry>();
    assert_send_sync::<WorkersAi>();
    assert_send_sync::<AiGateway>();
    assert_send_sync::<RigModel>();
    assert_send_sync::<RigEmbedding>();
    // Builders are moved, not shared: `Send` is enough.
    assert_send::<WorkersAiBuilder>();
    assert_send::<AiGatewayBuilder>();
};
