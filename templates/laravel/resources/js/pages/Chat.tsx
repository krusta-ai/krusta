import { Head } from '@inertiajs/react';
import { xsrfFetch } from '@krusta/chat';
import { KrustaChat } from '@krusta/chat/react';
import { createKrustaClient, type Message } from '@krusta/client';

import Layout from '@/components/Layout';

// `/krusta` is where `src/routes/web.rs` mounts the Krusta API. The session cookie identifies
// the user, and `xsrfFetch` sends the CSRF token Laravel expects on writes.
const client = createKrustaClient({ baseUrl: '/krusta', fetch: xsrfFetch() });

interface Props {
    agentId: string;
    threadId: string;
    resourceId: string;
    messages: Message[];
}

export default function Chat({ agentId, threadId, resourceId, messages }: Props) {
    return (
        <Layout>
            <Head title="Chat" />
            <KrustaChat
                key={threadId}
                className="w-full max-w-2xl"
                client={client}
                agentId={agentId}
                threadId={threadId}
                resourceId={resourceId}
                initialMessages={messages}
                storage={typeof window === 'undefined' ? undefined : window.sessionStorage}
            />
        </Layout>
    );
}
