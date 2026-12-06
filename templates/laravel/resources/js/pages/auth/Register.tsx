import { Form, Head, Link } from '@inertiajs/react';

import Field from '@/components/Field';
import Layout from '@/components/Layout';

export default function Register() {
    return (
        <Layout>
            <Head title="Sign up" />
            <Form
                action="/register"
                method="post"
                resetOnError={['password', 'password_confirmation']}
                className="flex w-full max-w-sm flex-col gap-4"
            >
                {({ errors, processing }) => (
                    <>
                        <h1 className="text-xl font-medium">Sign up</h1>
                        <Field label="Name" name="name" autoComplete="name" error={errors.name} />
                        <Field label="Email" name="email" type="email" autoComplete="email" error={errors.email} />
                        <Field
                            label="Password"
                            name="password"
                            type="password"
                            autoComplete="new-password"
                            error={errors.password}
                        />
                        <Field
                            label="Confirm password"
                            name="password_confirmation"
                            type="password"
                            autoComplete="new-password"
                        />
                        <button
                            type="submit"
                            disabled={processing}
                            className="rounded-sm bg-[#1b1b18] px-4 py-2 text-white disabled:opacity-50"
                        >
                            Sign up
                        </button>
                        <p className="text-sm text-[#706f6c]">
                            Already signed up?{' '}
                            <Link href="/login" className="underline">
                                Log in
                            </Link>
                        </p>
                    </>
                )}
            </Form>
        </Layout>
    );
}
