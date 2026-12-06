import { Head, Link, usePage } from '@inertiajs/react';

import Layout from '@/components/Layout';

export default function Welcome() {
    const { auth } = usePage<{ auth: { user: unknown } }>().props;

    return (
        <Layout>
            <Head title="Welcome" />
            <div className="flex max-w-xl flex-col gap-4 text-center">
                <h1 className="text-3xl font-medium">Your agent, inside your Laravel Rust app</h1>
                <p className="text-[#706f6c]">
                    Krusta serves the agent from this app: its routes, your users and your database. Log in and start a
                    conversation.
                </p>
                <Link
                    href={auth.user ? '/chat' : '/login'}
                    className="self-center rounded-sm bg-[#1b1b18] px-5 py-2 text-white"
                >
                    {auth.user ? 'Open the chat' : 'Log in'}
                </Link>
            </div>
        </Layout>
    );
}
