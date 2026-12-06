interface Props {
    label: string;
    name: string;
    type?: string;
    error?: string;
    autoComplete?: string;
}

export default function Field({ label, name, type = 'text', error, autoComplete }: Props) {
    return (
        <label className="flex flex-col gap-1 text-sm">
            {label}
            <input
                name={name}
                type={type}
                autoComplete={autoComplete}
                required
                className="rounded-sm border border-[#19140035] px-3 py-2"
            />
            {error && <span className="text-[#F53003]">{error}</span>}
        </label>
    );
}
