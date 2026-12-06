import { Link, usePage } from '@inertiajs/react';
import type { ReactNode } from 'react';

interface SharedProps {
    name: string;
    auth: { user: { name: string } | null };
    [key: string]: unknown;
}

export default function Layout({ children }: { children: ReactNode }) {
    const { name, auth } = usePage<SharedProps>().props;

    return (
        <div className="flex min-h-screen flex-col bg-[#FDFDFC] text-[#1b1b18]">
            <header className="flex items-center justify-between border-b border-[#19140035] px-6 py-4">
                <Link href="/" className="font-medium">
                    {name}
                </Link>
                <nav className="flex items-center gap-4 text-sm">
                    {auth.user ? (
                        <>
                            <Link href="/chat">Chat</Link>
                            <span className="text-[#706f6c]">{auth.user.name}</span>
                            <Link href="/logout" method="post" as="button" className="cursor-pointer">
                                Log out
                            </Link>
                        </>
                    ) : (
                        <>
                            <Link href="/login">Log in</Link>
                            <Link href="/register">Sign up</Link>
                        </>
                    )}
                </nav>
            </header>
            <main className="flex flex-1 flex-col items-center px-6 py-10">{children}</main>
        </div>
    );
}
