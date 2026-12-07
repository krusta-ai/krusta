import { getServer } from "@/api/client";
import { PageBody, PageTitle } from "@/components/page";
import { ServerForm } from "@/components/server-form";
import { Card } from "@/components/ui/card";

/**
 * Shown instead of the page while the server in use does not answer: says which URL was
 * tried and what a remote server needs, and lets the user pick another server or token.
 */
export function ConnectPanel() {
  const server = getServer();
  const remote = !server.startsWith("/");
  return (
    <PageBody className="max-w-xl">
      <PageTitle title="Connect to a Krusta server" />
      <Card className="flex flex-col gap-3 p-4">
        <p role="alert">
          Cannot reach <code className="font-mono">{server}</code>. Start the server, or pick another one below.
        </p>
        {remote && (
          <p className="text-subtle">
            A server on another origin must allow this Studio&apos;s origin,{" "}
            <code className="font-mono">{window.location.origin}</code>, in its CORS settings.
          </p>
        )}
        <ServerForm submitLabel="Connect" />
      </Card>
    </PageBody>
  );
}
