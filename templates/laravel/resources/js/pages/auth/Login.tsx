import { Form, Head, Link } from '@inertiajs/react';

import Field from '@/components/Field';
import Layout from '@/components/Layout';

export default function Login() {
    return (
        <Layout>
            <Head title="Log in" />
            <Form
                action="/login"
                method="post"
                resetOnError={['password']}
                className="flex w-full max-w-sm flex-col gap-4"
            >
                {({ errors, processing }) => (
                    <>
                        <h1 className="text-xl font-medium">Log in</h1>
                        <Field label="Email" name="email" type="email" autoComplete="email" error={errors.email} />
                        <Field
                            label="Password"
                            name="password"
                            type="password"
                            autoComplete="current-password"
                            error={errors.password}
                        />
                        <label className="flex items-center gap-2 text-sm">
                            <input type="checkbox" name="remember" value="true" /> Remember me
                        </label>
                        <button
                            type="submit"
                            disabled={processing}
                            className="rounded-sm bg-[#1b1b18] px-4 py-2 text-white disabled:opacity-50"
                        >
                            Log in
                        </button>
                        <p className="text-sm text-[#706f6c]">
                            No account yet?{' '}
                            <Link href="/register" className="underline">
                                Sign up
                            </Link>
                        </p>
                    </>
                )}
            </Form>
        </Layout>
    );
}
