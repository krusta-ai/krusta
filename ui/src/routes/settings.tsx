import { PageBody, PageTitle, TopBar } from "@/components/page";
import { ServerForm } from "@/components/server-form";
import { Card } from "@/components/ui/card";

/** The server to use and its access token. Stored in this browser only. */
export function SettingsPage() {
  return (
    <>
      <TopBar crumbs={<span>Settings</span>} />
      <PageBody className="max-w-xl">
        <PageTitle title="Settings" />
        <Card className="p-4">
          <ServerForm submitLabel="Save" />
        </Card>
      </PageBody>
    </>
  );
}
